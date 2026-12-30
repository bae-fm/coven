import CovenSequence.Announcements
import CovenSequence.SnapshotFiles

/-!
# Announcements that name files

An approved storage design that coven doesn't implement yet: an announcement
names the files of a complete snapshot instead of one body. This module adds the
rule of the files to today's `accepts` and `activation`, whose definitions stay
as they are.

`fits` is the rule. The files cover each slot through the coverage. In an
ordinary announcement, each file is in the audience's newest usable
announcement, or the announcing device wrote it, for no preparation, and it
reaches the audience's last raise or reset entry or further. A preparation names
files that its device wrote for it.

A device deletes the files that it wrote itself. So the device that names a file
outside the newest announcement is the one that knows whether the file is still
there, and no device has to remember which files older announcements named.
-/

namespace CovenSequence.SnapshotNames

open Announcements

variable {Aud : Type} [DecidableEq Aud]

/-- A file as an announcement names it: its writer, that writer's number for it,
the slots it covers, and whether it was written for a raise or reset. -/
structure FileName where
  writer : Nat
  number : Nat
  after : Nat
  through : Nat
  whole : Bool
  deriving DecidableEq

/-- What today's `Announcement` leaves out. -/
structure Naming (Aud : Type) where
  author : Announcement Aud → Nat
  files : Announcement Aud → List FileName

/-- Whether a device may load the announced snapshot under these raises and
resets (`usable_at`): each of the audience is within the announcement's
coverage or names the announcement, and one names it unless it is ordinary. -/
def usable (bounds : List (Announcements.Boundary Aud)) (a : Announcement Aud) : Bool :=
  bounds.all (fun b => b.named.aud != a.aud || decide (b.entry ≤ a.covers) ||
      b.named.slot == a.slot) &&
    (a.purpose == .ordinary || bounds.any fun b => b.named.slot == a.slot)

def newest (h : History Aud) (A : Aud) : Option (Announcement Aud) :=
  h.anns.find? fun a => a.aud == A && usable h.bounds a

def newestFiles (N : Naming Aud) (h : History Aud) (A : Aud) : List FileName :=
  ((newest h A).map N.files).getD []

/-- The files cover each slot through `n`, and none reaches past it. -/
def spans (fs : List FileName) (n : Nat) : Bool :=
  fs.all (fun f => decide (f.through ≤ n)) &&
    (List.range n).all fun s => fs.any fun f => decide (f.after ≤ s) && decide (s < f.through)

def fits (N : Naming Aud) (h : History Aud) (a : Announcement Aud) : Bool :=
  spans (N.files a) a.covers &&
    if a.purpose == .ordinary then
      (N.files a).all fun f => (newestFiles N h a.aud).contains f ||
        (f.writer == N.author a && !f.whole && boundsAtMost h.bounds a.aud f.through)
    else (N.files a).all fun f => f.writer == N.author a && f.whole

/-- Applies an entry: today's `step`, with an announcement whose files don't fit
refused. -/
def step (N : Naming Aud) (C : Checks Aud) (h : History Aud) : Announcements.Entry Aud → History Aud
  | .announce a => if fits N h a then Announcements.step C h (.announce a) else h
  | .activate x => Announcements.step C h (.activate x)

/-- The history of a device that read `es` and forgot nothing. -/
def full (N : Naming Aud) (C : Checks Aud) (es : List (Announcements.Entry Aud)) : History Aud :=
  es.foldl (step N C) History.empty

/-- What a rebuild reads: a circle below the store's version is rebuilt from the
store's newest ordinary announcement at a version of at most the circle's.
`below es` is the versions of the circles that, after `es`, are below the store
and not deleted. -/
structure Circles (Aud : Type) where
  store : Aud
  version : Announcement Aud → Nat
  below : List (Announcements.Entry Aud) → List Nat

/-- A rebuild of a circle at version `v` can start from `a`: the condition of
`rebuildReads`. -/
def starts (R : Circles Aud) (v : Nat) (a : Announcement Aud) : Bool :=
  a.aud == R.store && a.purpose == .ordinary && decide (R.version a ≤ v)

/-- `live es` is versions of circles below the store after `es`, and each was
one that the store had reached when it entered `live`: each ordinary announcement
of the store before it is at that version or a lower one. A circle that the
store's raise left below has such a version. A circle whose creation lands after
that raise, with a base below the store's version, may not: a device can have
forgotten the store's announcement at that version by then. -/
structure Reached (N : Naming Aud) (C : Checks Aud) (R : Circles Aud)
    (live : List (Announcements.Entry Aud) → List Nat) (es : List (Announcements.Entry Aud)) :
    Prop where
  below : ∀ before after, es = before ++ after → ∀ v ∈ live before, v ∈ R.below before
  enter : ∀ before e after, es = before ++ e :: after → ∀ v ∈ live (before ++ [e]),
    v ∈ live before ∨ ∀ a ∈ (full N C before).anns, a.aud = R.store →
      a.purpose = .ordinary → R.version a ≤ v

/-- No circle: what holds for it holds whatever circles there are. -/
def none_ : List (Announcements.Entry Aud) → List Nat := fun _ => []

variable {N : Naming Aud} {C : Checks Aud} {R : Circles Aud}
  {live : List (Announcements.Entry Aud) → List Nat}

omit [DecidableEq Aud] in
theorem mem_none {es : List (Announcements.Entry Aud)} {v : Nat} : v ∉ none_ es := by
  simp [none_]

theorem reached_none (es : List (Announcements.Entry Aud)) : Reached N C R none_ es :=
  ⟨fun _ _ _ _ m => absurd m mem_none, fun _ _ _ _ _ m => absurd m mem_none⟩

/-! ## What applying entries leaves true -/

theorem usable_iff {bounds : List (Announcements.Boundary Aud)} {a : Announcement Aud} :
    usable bounds a = true ↔
      (∀ b ∈ bounds, b.named.aud = a.aud → b.entry ≤ a.covers ∨ b.named.slot = a.slot) ∧
        (a.purpose = .ordinary ∨ ∃ b ∈ bounds, b.named.slot = a.slot) := by
  simp only [usable, Bool.and_eq_true, List.all_eq_true, Bool.or_eq_true, bne_iff_ne, ne_eq,
    decide_eq_true_eq, beq_iff_eq, List.any_eq_true]
  constructor
  · rintro ⟨h, p⟩
    exact ⟨fun b hb ha => ((h b hb).imp_left fun x => x.resolve_left (Classical.not_not.mpr ha)), p⟩
  · rintro ⟨h, p⟩
    refine ⟨fun b hb => ?_, p⟩
    by_cases ha : b.named.aud = a.aud
    · exact (h b hb ha).imp_left Or.inr
    · exact .inl (.inl ha)

theorem step_cases (h : History Aud) (e : Announcements.Entry Aud) :
    step N C h e = h ∨ step N C h e = Announcements.step C h e := by
  cases e with
  | announce a => simp only [step]; split <;> simp
  | activate x => exact .inr rfl

/-- Induction that adds the last entry. -/
theorem snoc_induction {α : Type} {P : List α → Prop} (nil : P [])
    (snoc : ∀ es e, P es → P (es ++ [e])) (es : List α) : P es := by
  rw [← List.reverse_reverse es]
  induction es.reverse with
  | nil => exact nil
  | cons e rest ih => rw [List.reverse_cons]; exact snoc _ e ih

/-- `Sound`, and three facts about the raises and resets: each names an
announcement that isn't ordinary, they are newest first, and nothing is at or
past slot `s`. -/
structure Good (h : History Aud) (s : Nat) : Prop where
  sound : Sound h
  below : Below h s
  prep : ∀ b ∈ h.bounds, b.named.purpose ≠ .ordinary
  newestFirst : h.bounds.Pairwise fun newer older => older.entry < newer.entry

theorem good_step {h : History Aud} {e : Announcements.Entry Aud} {s : Nat} (good : Good h e.slot)
    (lt : e.slot < s) : Good (step N C h e) s := by
  have wide : Below h s :=
    ⟨fun a m => Nat.lt_trans (good.below.1 a m) lt, fun b m => Nat.lt_trans (good.below.2 b m) lt⟩
  rcases step_cases (N := N) (C := C) h e with eq | eq
  · rw [eq]; exact ⟨good.sound, wide, good.prep, good.newestFirst⟩
  · rw [eq]
    refine ⟨sound_step C good.sound e good.below, below_step C wide lt, ?_, ?_⟩
    · cases e with
      | announce a =>
        simp only [Announcements.step]; split <;> exact good.prep
      | activate x =>
        simp only [Announcements.step]
        split
        · rename_i b act
          obtain ⟨r, _, hr, rfl⟩ := activation_spec act
          intro b' m
          rcases List.mem_cons.mp m with rfl | m
          · rw [(activates_spec hr).2.1]; cases x.kind <;> simp [Kind.purpose]
          · exact good.prep b' m
        · exact good.prep
    · cases e with
      | announce a =>
        simp only [Announcements.step]; split <;> exact good.newestFirst
      | activate x =>
        simp only [Announcements.step]
        split
        · rename_i b act
          obtain ⟨r, _, _, rfl⟩ := activation_spec act
          exact List.pairwise_cons.mpr ⟨good.below.2, good.newestFirst⟩
        · exact good.newestFirst

theorem full_snoc (es : List (Announcements.Entry Aud)) (e : Announcements.Entry Aud) :
    full N C (es ++ [e]) = step N C (full N C es) e := by
  simp [full, List.foldl_append]

theorem good_full : ∀ {es : List (Announcements.Entry Aud)} {s : Nat}, Increasing es →
    (∀ e ∈ es, e.slot < s) → Good (full N C es) s := by
  intro es
  induction es using snoc_induction with
  | nil =>
    intro s _ _
    exact ⟨sound_empty, below_empty s, by simp [full, History.empty], by simp [full, History.empty]⟩
  | snoc es e ih =>
    intro s inc lt
    rw [full_snoc]
    obtain ⟨inc', _, cross⟩ := List.pairwise_append.mp inc
    exact good_step (ih inc' fun x m => cross x m e (by simp)) (lt e (by simp))

/-! ## A forgotten announcement is read by no rule -/

/-- What `forgettable` says of an announcement, for the history that has
everything: another of its audience covers more, a later one is ordinary, no
raise or reset names it, it is below `first`, and no rebuild of a circle at a
version of `live` starts from it. -/
structure Gone (first : Nat) (R : Circles Aud) (live : List Nat) (h : History Aud)
    (r : Announcement Aud) : Prop where
  exceeded : ∃ p ∈ h.anns, p.aud = r.aud ∧ r.covers < p.covers
  newer : ∃ o ∈ h.anns, o.aud = r.aud ∧ o.purpose = .ordinary ∧ r.slot < o.slot
  unnamed : ∀ b ∈ h.bounds, b.named.slot ≠ r.slot
  below : r.slot < first
  unbuilt : ∀ v ∈ live, starts R v r = true →
    ∃ o ∈ h.anns, starts R v o = true ∧ r.slot < o.slot

theorem step_anns_mono (h : History Aud) (e : Announcements.Entry Aud) :
    ∀ a ∈ h.anns, a ∈ (step N C h e).anns := by
  rcases step_cases (N := N) (C := C) h e with eq | eq <;> rw [eq]
  · exact fun _ m => m
  · exact (step_mono C h e).1

/-- **A forgotten announcement stays unread.** No later entry names one, since
another already covers more. -/
theorem gone_step {first : Nat} {live live' : List Nat} {h : History Aud}
    {e : Announcements.Entry Aud} (good : Good h e.slot)
    (arise : ∀ v ∈ live', v ∈ live ∨ ∀ a ∈ h.anns, a.aud = R.store → a.purpose = .ordinary →
      R.version a ≤ v)
    {r : Announcement Aud} (mem : r ∈ h.anns) (gone : Gone first R live h r) :
    Gone first R live' (step N C h e) r := by
  have mono := step_anns_mono (N := N) (C := C) h e
  obtain ⟨p, hp, pa, pc⟩ := gone.exceeded
  obtain ⟨o, ho, rest⟩ := gone.newer
  refine ⟨⟨p, mono p hp, pa, pc⟩, ⟨o, mono o ho, rest⟩, ?_, gone.below, fun v hv is => ?_⟩
  rotate_left
  · rcases arise v hv with old | low
    · obtain ⟨q, hq, x⟩ := gone.unbuilt v old is
      exact ⟨q, mono q hq, x⟩
    · simp only [starts, Bool.and_eq_true, beq_iff_eq, decide_eq_true_eq] at is
      have oa : o.aud = R.store := rest.1.trans is.1.1
      exact ⟨o, mono o ho, by simp [starts, oa, rest.2.1, low o ho oa rest.2.1], rest.2.2⟩
  rcases step_cases (N := N) (C := C) h e with eq | eq <;> rw [eq]
  · exact gone.unnamed
  cases e with
  | announce a => simp only [Announcements.step]; split <;> exact gone.unnamed
  | activate x =>
    simp only [Announcements.step]
    split
    · rename_i b act
      obtain ⟨r', find, hr, rfl⟩ := activation_spec act
      intro b' m same
      rcases List.mem_cons.mp m with rfl | m
      · have eq' := slot_inj good.sound.ordered (named_spec find).1 mem same
        subst eq'
        have := coverAtMost_iff.mp (activates_spec hr).2.2.1 p hp pa
        omega
      · exact gone.unnamed b' m same
    · exact gone.unnamed

omit [DecidableEq Aud] in
theorem increasing_prefix {es : List (Announcements.Entry Aud)} {before after : List (Announcements.Entry Aud)}
    (inc : Increasing es) (eq : es = before ++ after) : Increasing before := by
  subst eq; exact (List.pairwise_append.mp inc).1

theorem good_at {es done rest : List (Announcements.Entry Aud)} {e : Announcements.Entry Aud}
    (inc : Increasing es) (eq : es = done ++ e :: rest) : Good (full N C done) e.slot := by
  subst eq
  obtain ⟨inc', _, cross⟩ := List.pairwise_append.mp inc
  exact good_full inc' fun x m => cross x m e List.mem_cons_self

omit [DecidableEq Aud] in
/-- What holds after `before`, and stays with each entry, holds at the end. -/
theorem later {es : List (Announcements.Entry Aud)} {P : List (Announcements.Entry Aud) → Prop}
    (keep : ∀ done e rest, es = done ++ e :: rest → P done → P (done ++ [e])) :
    ∀ after before, es = before ++ after → P before → P es
  | [], before, eq, p => by simpa [eq] using p
  | e :: rest, before, eq, p =>
    later keep rest (before ++ [e]) (by simp [eq]) (keep before e rest eq p)

theorem Reached.prefix {before after : List (Announcements.Entry Aud)}
    (reached : Reached N C R live (before ++ after)) : Reached N C R live before :=
  ⟨fun done rest eq => reached.below done (rest ++ after) (by simp [eq]),
    fun done e rest eq => reached.enter done e (rest ++ after) (by simp [eq])⟩

theorem gone_later {first : Nat} {before after : List (Announcements.Entry Aud)}
    (inc : Increasing (before ++ after)) (reached : Reached N C R live (before ++ after))
    {r : Announcement Aud} (mem : r ∈ (full N C before).anns)
    (gone : Gone first R (live before) (full N C before) r) :
    r ∈ (full N C (before ++ after)).anns ∧
      Gone first R (live (before ++ after)) (full N C (before ++ after)) r :=
  later (P := fun es => r ∈ (full N C es).anns ∧ Gone first R (live es) (full N C es) r)
    (fun done e rest eq p => by
      rw [full_snoc]
      exact ⟨step_anns_mono _ e r p.1,
        gone_step (good_at inc eq) (reached.enter done e rest eq) p.1 p.2⟩)
    after before rfl ⟨mem, gone⟩

/-- **The newest usable announcement is never gone.** -/
theorem newest_not_gone {first s : Nat} {live : List Nat} {h : History Aud} (good : Good h s) {A : Aud}
    {r : Announcement Aud} (found : newest h A = some r) : ¬ Gone first R live h r := by
  intro gone
  have mem := List.mem_of_find?_eq_some found
  have ok := List.find?_some found
  simp only [Bool.and_eq_true, beq_iff_eq] at ok
  obtain ⟨o, ho, oa, op, os⟩ := gone.newer
  have more := good.sound.monotone o ho r mem oa.symm os
  have use : usable h.bounds o = true := by
    refine usable_iff.mpr ⟨fun b hb ba => ?_, .inl op⟩
    rcases (usable_iff.mp ok.2).1 b hb (ba.trans oa) with le | same
    · exact .inl (Nat.le_trans le more)
    · exact absurd same (gone.unnamed b hb)
  have := find_newest good.sound.ordered found o ho (by simp [oa, ok.1, use])
  omega

/-- **What a rebuild starts from is never gone.** -/
theorem rebuild_not_gone {first s v : Nat} {live : List Nat} {h : History Aud} (good : Good h s)
    (circle : v ∈ live) {r : Announcement Aud} (found : h.anns.find? (starts R v) = some r) :
    ¬ Gone first R live h r := by
  intro gone
  obtain ⟨o, ho, is, os⟩ := gone.unbuilt v circle (List.find?_some found)
  have := find_newest good.sound.ordered found o ho is
  omega

/-! ## Devices that forget and load -/

/-- `h` is a device's history, `g` the one that has everything: the same raises
and resets, and of the announcements at least each that a rule can still read. -/
structure Keeps (first : Nat) (R : Circles Aud) (live : List Nat) (h g : History Aud) :
    Prop where
  bounds : h.bounds = g.bounds
  sub : h.anns.Sublist g.anns
  gone : ∀ r ∈ g.anns, r ∉ h.anns → Gone first R live g r

theorem Keeps.agree {first s : Nat} {live : List Nat} {h g : History Aud}
    (keeps : Keeps first R live h g)
    (good : Good g s) : Agree h g := by
  refine ⟨keeps.bounds, keeps.sub, good.sound.ordered, fun p hp => ?_, fun r hr out =>
    (keeps.gone r hr out).exceeded⟩
  obtain ⟨m, hm, ma, pm, top⟩ := exists_greatest hp
  refine ⟨m, Classical.byContradiction fun out => ?_, ma, pm⟩
  obtain ⟨q, hq, qa, lt⟩ := (keeps.gone m hm out).exceeded
  have := top q hq (qa.trans ma)
  omega

omit [DecidableEq Aud] in
/-- The first match of a list is the first match of a part of it that has it. -/
theorem find_part {p : Announcement Aud → Bool} : ∀ {h g : List (Announcement Aud)},
    h.Sublist g → Ordered g → (∀ r, g.find? p = some r → r ∈ h) → h.find? p = g.find? p := by
  intro h g sub
  induction sub with
  | slnil => intros; rfl
  | @cons h g a sub ih =>
    intro ordered found
    rw [Ordered, List.pairwise_cons] at ordered
    by_cases pa : p a = true
    · have mem := sub.subset (found a (by simp [pa]))
      exact absurd (ordered.1 a mem) (Nat.lt_irrefl _)
    · have skip : (a :: g).find? p = g.find? p := by simp [pa]
      rw [skip] at found ⊢
      exact ih ordered.2 found
  | @cons_cons h g a sub ih =>
    intro ordered found
    rw [Ordered, List.pairwise_cons] at ordered
    by_cases pa : p a = true
    · simp [pa]
    · have skip : (a :: g).find? p = g.find? p := by simp [pa]
      have skip' : (a :: h).find? p = h.find? p := by simp [pa]
      rw [skip] at found
      rw [skip, skip']
      refine ih ordered.2 fun r hr => ?_
      rcases List.mem_cons.mp (found r hr) with rfl | m
      · exact absurd (List.find?_some hr) pa
      · exact m

theorem Keeps.same_newest {first s : Nat} {live : List Nat} {h g : History Aud}
    (keeps : Keeps first R live h g)
    (good : Good g s) (A : Aud) : newest h A = newest g A := by
  unfold SnapshotNames.newest
  rw [keeps.bounds]
  refine find_part keeps.sub good.sound.ordered fun r found => ?_
  exact Classical.byContradiction fun out =>
    newest_not_gone good (A := A) found (keeps.gone r (List.mem_of_find?_eq_some found) out)

theorem Keeps.same_fits {first s : Nat} {live : List Nat} {h g : History Aud}
    (keeps : Keeps first R live h g)
    (good : Good g s) (a : Announcement Aud) : fits N h a = fits N g a := by
  simp only [SnapshotNames.fits, newestFiles, keeps.same_newest good, keeps.bounds]

theorem Keeps.same_rebuild {first s v : Nat} {live : List Nat} {h g : History Aud}
    (keeps : Keeps first R live h g) (good : Good g s) (circle : v ∈ live) :
    h.anns.find? (starts R v) = g.anns.find? (starts R v) :=
  find_part keeps.sub good.sound.ordered fun r found =>
    Classical.byContradiction fun out =>
      rebuild_not_gone good circle found (keeps.gone r (List.mem_of_find?_eq_some found) out)

theorem Keeps.step {first : Nat} {live live' : List Nat} {h g : History Aud}
    {e : Announcements.Entry Aud} (keeps : Keeps first R live h g) (good : Good g e.slot)
    (arise : ∀ v ∈ live', v ∈ live ∨ ∀ a ∈ g.anns, a.aud = R.store → a.purpose = .ordinary →
      R.version a ≤ v) :
    Keeps first R live' (step N C h e) (step N C g e) := by
  have agree := keeps.agree good
  have stays : ∀ r ∈ g.anns, r ∉ h.anns → 
      Gone first R live' (SnapshotNames.step N C g e) r :=
    fun r hr out => gone_step good arise hr (keeps.gone r hr out)
  cases e with
  | announce a =>
    simp only [SnapshotNames.step, Announcements.step, keeps.same_fits good,
      accepts_agree C agree a] at stays ⊢
    split
    · split
      · rename_i f ac
        simp only [f, ac, ite_true] at stays
        refine ⟨keeps.bounds, keeps.sub.cons_cons a, fun r hr out => ?_⟩
        rcases List.mem_cons.mp hr with rfl | hr
        · exact absurd List.mem_cons_self out
        · exact stays r hr fun m => out (List.mem_cons_of_mem _ m)
      · rename_i f ac
        simp only [f, ac, ite_true] at stays
        exact ⟨keeps.bounds, keeps.sub, stays⟩
    · rename_i f
      simp only [f] at stays
      exact ⟨keeps.bounds, keeps.sub, stays⟩
  | activate x =>
    simp only [SnapshotNames.step, Announcements.step, activation_agree C agree x] at stays ⊢
    split
    · rename_i b act
      simp only [act] at stays
      exact ⟨by simp [keeps.bounds], keeps.sub, stays⟩
    · rename_i act
      simp only [act] at stays
      exact ⟨keeps.bounds, keeps.sub, stays⟩

theorem Keeps.forget {first at_ s : Nat} {live : List Nat} {h g : History Aud}
    (keeps : Keeps first R live h g) (good : Good g s) (le : at_ ≤ first) (journal : List Nat)
    {below : List Nat} (sub : ∀ v ∈ live, v ∈ below) :
    let rebuilds := rebuildReads R.store R.version below h
    Keeps first R live (without (forgettable at_ journal rebuilds h) h) g := by
  intro rebuilds
  refine ⟨keeps.bounds, List.filter_sublist.trans keeps.sub, fun r hr out => ?_⟩
  by_cases mem : r ∈ h.anns
  · have forgets : forgettable at_ journal rebuilds h r = true := by
      cases eq : forgettable at_ journal rebuilds h r with
      | true => rfl
      | false => exact absurd (List.mem_filter.mpr ⟨mem, by simp [eq]⟩) out
    obtain ⟨un, ⟨p, hp, x⟩, lt, ⟨o, ho, y⟩, _, unread⟩ := forgettable_iff.mp forgets
    refine ⟨⟨p, keeps.sub.subset hp, x⟩, ⟨o, keeps.sub.subset ho, y⟩, keeps.bounds ▸ un, by omega,
      fun v hv is => ?_⟩
    cases found : h.anns.find? (starts R v) with
    | none => exact absurd is (List.find?_eq_none.mp found r mem)
    | some q =>
      have hq := List.mem_of_find?_eq_some found
      have ordered : Ordered h.anns := good.sound.ordered.sublist keeps.sub
      have le := find_newest ordered found r mem is
      have reads : q.slot ∈ rebuilds := List.mem_filterMap.mpr ⟨v, sub v hv, by
        show (h.anns.find? (starts R v)).map (·.slot) = some q.slot
        simp [found]⟩
      have other : r.slot ≠ q.slot := by
        intro same
        simp only [starts, Bool.and_eq_true, beq_iff_eq] at is
        rcases unread with no | no
        · exact no is.1.2
        · exact no (same ▸ reads)
      exact ⟨q, keeps.sub.subset hq, List.find?_some found, by omega⟩
  · exact keeps.gone r hr mem

/-- The histories a device can have after reading `es`, when no floor it read
had a `first` past the given one. A device reads the next entry, forgets, except
what a rebuild reads, or loads a snapshot. A loaded history has each raise and reset with the answer its
entry got. An announcement is missing from it only when a device that wrote one
of the files had forgotten it: `wrote r` is what that device had read, and
`had r` its history. Different files may come from devices that forgot
different announcements. -/
inductive Reaches (N : Naming Aud) (C : Checks Aud) (R : Circles Aud) (first : Nat) :
    List (Announcements.Entry Aud) → History Aud → Prop
  | start : Reaches N C R first [] History.empty
  | read {es : List (Announcements.Entry Aud)} {h : History Aud} (e : Announcements.Entry Aud) :
      Reaches N C R first es h → Reaches N C R first (es ++ [e]) (step N C h e)
  | forget {es : List (Announcements.Entry Aud)} {h : History Aud} (at_ : Nat) (journal : List Nat) :
      at_ ≤ first → Reaches N C R first es h →
        Reaches N C R first es
          (without (forgettable at_ journal (rebuildReads R.store R.version (R.below es) h) h) h)
  | load {es : List (Announcements.Entry Aud)} (present : Announcement Aud → Bool)
      (wrote : Announcement Aud → List (Announcements.Entry Aud)) (had : Announcement Aud → History Aud) :
      (∀ r ∈ (full N C es).anns, present r = false → Reaches N C R first (wrote r) (had r)) →
      (∀ r ∈ (full N C es).anns, present r = false → (∃ after, es = wrote r ++ after) ∧
        r ∈ (full N C (wrote r)).anns ∧ r ∉ (had r).anns) →
      Reaches N C R first es ⟨(full N C es).anns.filter present, (full N C es).bounds⟩

omit [DecidableEq Aud] in
theorem bounded (es : List (Announcements.Entry Aud)) : ∃ s, ∀ e ∈ es, e.slot < s := by
  induction es with
  | nil => exact ⟨0, by simp⟩
  | cons e rest ih =>
    obtain ⟨s, h⟩ := ih
    refine ⟨max s (e.slot + 1), fun x m => ?_⟩
    rcases List.mem_cons.mp m with rfl | m
    · omega
    · have := h x m; omega

theorem reaches_keeps {first : Nat} {es : List (Announcements.Entry Aud)} {h : History Aud}
    (reaches : Reaches N C R first es h) (inc : Increasing es)
    (reached : Reached N C R live es) : Keeps first R (live es) h (full N C es) := by
  induction reaches with
  | start => exact ⟨rfl, List.Sublist.refl _, fun r m => by simp [full, History.empty] at m⟩
  | @read es h e _ ih =>
    obtain ⟨inc', _, cross⟩ := List.pairwise_append.mp inc
    rw [full_snoc]
    exact (ih inc' reached.prefix).step (good_full inc' fun x m => cross x m e (by simp))
      (reached.enter es e [] rfl)
  | @forget es h at_ journal le _ ih =>
    obtain ⟨s, lt⟩ := bounded es
    exact (ih inc reached).forget (good_full inc lt) le journal (reached.below es [] (by simp))
  | @load es present wrote had _ facts ih =>
    refine ⟨rfl, List.filter_sublist, fun r hr out => ?_⟩
    have absent : present r = false := by
      cases eq : present r with
      | false => rfl
      | true => exact absurd (List.mem_filter.mpr ⟨hr, eq⟩) out
    obtain ⟨⟨after, eq⟩, mem, lost⟩ := facts r hr absent
    have gone := (ih r hr absent (increasing_prefix inc eq)
      (Reached.prefix (after := after) (eq ▸ reached))).gone r mem lost
    have := (gone_later (after := after) (eq ▸ inc) (eq ▸ reached) mem gone).2
    rwa [← eq] at this

/-- **What a device forgot, or never got from the files it loaded, changes no
answer.** It accepts each announcement, applies each raise and reset, and picks
the newest usable announcement as the device that has everything does. -/
theorem answer_same {first : Nat} {es : List (Announcements.Entry Aud)} {h : History Aud}
    (reaches : Reaches N C R first es h) (inc : Increasing es) :
    (∀ a, (fits N h a && accepts C h a) = (fits N (full N C es) a && accepts C (full N C es) a)) ∧
      (∀ x, activation C h x = activation C (full N C es) x) ∧
      (∀ A, newest h A = newest (full N C es) A) ∧
      h.bounds = (full N C es).bounds := by
  obtain ⟨s, lt⟩ := bounded es
  have good : Good (full N C es) s := good_full inc lt
  have keeps := reaches_keeps reaches inc (reached_none es)
  have agree := keeps.agree good
  exact ⟨fun a => by rw [keeps.same_fits good, accepts_agree C agree], activation_agree C agree,
    keeps.same_newest good, keeps.bounds⟩

/-- **A device rebuilds a circle from the same announcement as each other one**,
when the circle's version is one that the store had reached (`Reached`). -/
theorem rebuild_same {first : Nat} {es : List (Announcements.Entry Aud)} {h : History Aud}
    (reaches : Reaches N C R first es h) (inc : Increasing es) (reached : Reached N C R live es)
    {v : Nat} (circle : v ∈ live es) :
    h.anns.find? (starts R v) = (full N C es).anns.find? (starts R v) := by
  obtain ⟨s, lt⟩ := bounded es
  exact (reaches_keeps reaches inc reached).same_rebuild (good_full inc lt) circle

/-! ## A deleted file is named by nothing that is read -/

/-- Each announcement that names `f` is gone. -/
def Unread (N : Naming Aud) (first : Nat) (R : Circles Aud) (live : List Nat) (h : History Aud)
    (f : FileName) : Prop :=
  ∀ r ∈ h.anns, f ∈ N.files r → Gone first R live h r

/-- `f`'s writer names it in none of these entries: none of its operations that
are still open names the file, or it was removed and is allowed nothing. -/
def Released (N : Naming Aud) (C : Checks Aud) (f : FileName) (es : List (Announcements.Entry Aud)) : Prop :=
  ∀ a, Announcements.Entry.announce a ∈ es → N.author a = f.writer → f ∈ N.files a →
    ∀ bounds, C.allowed bounds a = false

theorem files_from {h : History Aud} {a : Announcement Aud} (fit : fits N h a = true)
    {f : FileName} (mem : f ∈ N.files a) :
    f ∈ newestFiles N h a.aud ∨ f.writer = N.author a := by
  simp only [fits, Bool.and_eq_true] at fit
  have rule := fit.2
  split at rule
  · have := List.all_eq_true.mp rule f mem
    simp only [Bool.or_eq_true, Bool.and_eq_true, beq_iff_eq, List.contains_iff_mem] at this
    exact this.imp_right fun x => x.1.1
  · have := List.all_eq_true.mp rule f mem
    simp only [Bool.and_eq_true, beq_iff_eq] at this
    exact .inr this.1

theorem unread_step {first : Nat} {live live' : List Nat} {h : History Aud}
    {e : Announcements.Entry Aud} (good : Good h e.slot)
    (arise : ∀ v ∈ live', v ∈ live ∨ ∀ a ∈ h.anns, a.aud = R.store → a.purpose = .ordinary →
      R.version a ≤ v)
    {f : FileName} (unread : Unread N first R live h f) (released : Released N C f [e]) :
    Unread N first R live' (step N C h e) f := by
  intro r hr names
  by_cases old : r ∈ h.anns
  · exact gone_step good arise old (unread r old names)
  exfalso
  cases e with
  | activate x =>
    simp only [step, Announcements.step] at hr
    split at hr <;> exact old hr
  | announce a =>
    simp only [step, Announcements.step] at hr
    split at hr
    · rename_i fit
      split at hr
      · rename_i ok
        rcases List.mem_cons.mp hr with rfl | hr
        · rcases files_from fit names with m | own
          · cases found : newest h r.aud with
            | none => simp [newestFiles, found] at m
            | some n =>
              simp only [newestFiles, found, Option.map_some, Option.getD_some] at m
              exact newest_not_gone good found (unread n (List.mem_of_find?_eq_some found) m)
          · have no := released r (by simp) own.symm names h.bounds
            simp [accepts, no] at ok
        · exact old hr
      · exact old hr
    · exact old hr

/-- The files a listing of `writer`'s folder deletes: those that no announcement
the device keeps names, and no operation of its own that is still open does. -/
def deleted (N : Naming Aud) (h : History Aud) (writer : Nat) (opens listed : List FileName) :
    List FileName :=
  listed.filter fun f => f.writer == writer && h.anns.all (fun r => !(N.files r).contains f) &&
    !opens.contains f

omit [DecidableEq Aud] in
theorem mem_deleted {h : History Aud} {writer : Nat} {opens listed : List FileName}
    {f : FileName} :
    f ∈ deleted N h writer opens listed ↔
      f ∈ listed ∧ f.writer = writer ∧ (∀ r ∈ h.anns, f ∉ N.files r) ∧ f ∉ opens := by
  simp [deleted, and_assoc]

/-- After a device deletes `f`, each announcement that names it stays gone. -/
theorem unread_later {first writer : Nat} {read rest : List (Announcements.Entry Aud)}
    {h : History Aud} {opens listed : List FileName} (reaches : Reaches N C R first read h)
    (inc : Increasing (read ++ rest)) (reached : Reached N C R live (read ++ rest)) {f : FileName}
    (del : f ∈ deleted N h writer opens listed) (released : Released N C f rest) :
    Unread N first R (live (read ++ rest)) (full N C (read ++ rest)) f := by
  have keeps := reaches_keeps reaches (increasing_prefix inc rfl) reached.prefix
  refine (later (es := read ++ rest)
    (P := fun es => (∃ more, es = read ++ more) ∧ Unread N first R (live es) (full N C es) f)
    (by
      rintro done e tail eq ⟨⟨more, rfl⟩, u⟩
      refine ⟨⟨more ++ [e], by simp⟩, ?_⟩
      rw [full_snoc]
      refine unread_step (good_at inc eq) (reached.enter _ e tail eq) u fun a ma => released a ?_
      rw [List.append_assoc] at eq
      rw [List.append_cancel_left eq, ← List.mem_singleton.mp ma]
      simp)
    rest read rfl ⟨⟨[], by simp⟩, fun r hr names => keeps.gone r hr fun m =>
      (mem_deleted.mp del).2.2.1 r m names⟩).2

/-- **Once a device deletes a file, no snapshot that is read names it.** The
device may have read the log up to any slot, and have forgotten or loaded
whatever it did. After any later entries, the file is in no newest usable
announcement, in none that an applied raise or reset names, and in none at or
past `first`, from which floors pick theirs (`Announcements.floor_names_kept`). -/
theorem deleted_stays_unread {first writer : Nat} {read rest : List (Announcements.Entry Aud)}
    {h : History Aud} {opens listed : List FileName} (reaches : Reaches N C R first read h)
    (inc : Increasing (read ++ rest)) {f : FileName} (del : f ∈ deleted N h writer opens listed)
    (released : Released N C f rest) :
    let g := full N C (read ++ rest)
    (∀ A r, newest g A = some r → f ∉ N.files r) ∧ (∀ b ∈ g.bounds, f ∉ N.files b.named) ∧
      ∀ r ∈ g.anns, first ≤ r.slot → f ∉ N.files r := by
  have unread := unread_later reaches inc (reached_none _) del released
  obtain ⟨s, lt⟩ := bounded (read ++ rest)
  have good : Good (full N C (read ++ rest)) s := good_full inc lt
  refine ⟨fun A r found names => ?_, fun b hb names => ?_, fun r hr le names => ?_⟩
  · exact newest_not_gone good found (unread r (List.mem_of_find?_eq_some found) names)
  · exact (unread b.named (good.sound.named b hb).1 names).unnamed b hb rfl
  · have := (unread r hr names).below
    omega

/-- **Nor does the announcement that a circle is rebuilt from**, when the
circle's version is one that the store had reached (`Reached`). -/
theorem deleted_stays_unbuilt {first writer : Nat} {read rest : List (Announcements.Entry Aud)}
    {h : History Aud} {opens listed : List FileName} (reaches : Reaches N C R first read h)
    (inc : Increasing (read ++ rest)) (reached : Reached N C R live (read ++ rest))
    {f : FileName} (del : f ∈ deleted N h writer opens listed) (released : Released N C f rest)
    {v : Nat} (circle : v ∈ live (read ++ rest)) {r : Announcement Aud}
    (found : (full N C (read ++ rest)).anns.find? (starts R v) = some r) : f ∉ N.files r := by
  obtain ⟨s, lt⟩ := bounded (read ++ rest)
  exact fun names => rebuild_not_gone (good_full inc lt) circle found
    (unread_later reaches inc reached del released r (List.mem_of_find?_eq_some found) names)

/-! ## An uploaded file can be announced -/

theorem spans_iff {fs : List FileName} {n : Nat} :
    spans fs n = true ↔
      (∀ f ∈ fs, f.through ≤ n) ∧ ∀ s, s < n → ∃ f ∈ fs, f.after ≤ s ∧ s < f.through := by
  simp [spans]

/-- **A device can announce the files it uploaded, whatever was accepted since.**
A refused announcement, or one that another device's overtook, loses no upload
that reaches the last raise or reset entry of its audience. The device names its
own files with those of the newest usable announcement, if there is one, which
cover the slots through `n`. It may leave out each of those that one of its own
covers. The coverage has to reach each accepted announcement's: when an accepted
preparation covers more than the device's files do, it writes one more file for
the slots after them. -/
theorem announce_again {h : History Aud} {a : Announcement Aud} {n : Nat}
    (complete : spans (newestFiles N h a.aud) n = true) (ordinary : a.purpose = .ordinary)
    (from_ : ∀ g ∈ N.files a, g ∈ newestFiles N h a.aud ∨
      (g.writer = N.author a ∧ g.whole = false ∧ boundsAtMost h.bounds a.aud g.through = true))
    (left : ∀ g ∈ newestFiles N h a.aud,
      ∃ f ∈ N.files a, f.after ≤ g.after ∧ g.through ≤ f.through)
    (within : ∀ g ∈ N.files a, g.through ≤ a.covers)
    (rest : ∀ s, n ≤ s → s < a.covers → ∃ f ∈ N.files a, f.after ≤ s ∧ s < f.through)
    (later : a.covers < a.slot) (most : coverAtMost h.anns a.aud a.covers = true)
    (entries : boundsAtMost h.bounds a.aud a.covers = true)
    (allowed : C.allowed h.bounds a = true) :
    a ∈ (step N C h (.announce a)).anns := by
  obtain ⟨_, all⟩ := spans_iff.mp complete
  have fit : fits N h a = true := by
    simp only [fits, Bool.and_eq_true, ordinary, beq_self_eq_true, ite_true, List.all_eq_true]
    refine ⟨spans_iff.mpr ⟨within, fun s lt => ?_⟩, fun g m => ?_⟩
    · by_cases old : s < n
      · obtain ⟨g, m, ga, gb⟩ := all s old
        obtain ⟨f, mf, la, lb⟩ := left g m
        exact ⟨f, mf, by omega, by omega⟩
      · exact rest s (by omega) lt
    · rcases from_ g m with m | ⟨own, part, epoch⟩
      · simp [m]
      · simp [own, part, epoch]
  have ok : accepts C h a = true := by simp [accepts, later, most, entries, allowed]
  simp [step, Announcements.step, fit, ok]

/-! ## A loaded snapshot is one epoch's state -/

section Content

variable {Key Rec : Type} (Same : Rec → Rec → Prop)
  (state : Aud → Nat → Nat → Key → Rec) (recs : FileName → Key → Option Rec)

/-- The audience's epoch at slot `s`: the announcement that its last raise or
reset entry through `s` names, or 0 before any. -/
def epoch (bounds : List (Announcements.Boundary Aud)) (A : Aud) (s : Nat) : Nat :=
  ((bounds.find? fun b => b.named.aud == A && decide (b.entry ≤ s)).map (·.named.slot)).getD 0

def stored (f : FileName) : SnapshotFiles.File Key Rec := ⟨f.after, f.through, recs f⟩

/-- What the device wrote for an accepted announcement: a preparation's files have the
state its epoch starts from, and another file has the state of the epoch that
the device was in when it had applied `through`. -/
def Wrote (N : Naming Aud) (h : History Aud) (a : Announcement Aud) : Prop :=
  ∀ f ∈ N.files a, f ∉ newestFiles N h a.aud ∨ a.purpose ≠ .ordinary →
    SnapshotFiles.Honest Same
      (state a.aud (if a.purpose = .ordinary then epoch h.bounds a.aud f.through else a.slot))
      (stored recs f)

/-- The announcement's files are a complete snapshot of epoch `e`. -/
def Complete (N : Naming Aud) (e : Nat) (a : Announcement Aud) : Prop :=
  spans (N.files a) a.covers = true ∧
    ∀ f ∈ N.files a, SnapshotFiles.Honest Same (state a.aud e) (stored recs f)

/-- Each preparation is complete for the epoch it would begin, and each ordinary
announcement that covers its audience's raises and resets is complete for the
last one's. -/
def AllComplete (N : Naming Aud) (h : History Aud) : Prop :=
  ∀ a ∈ h.anns, (a.purpose ≠ .ordinary → Complete Same state recs N a.slot a) ∧
    (a.purpose = .ordinary → boundsAtMost h.bounds a.aud a.covers = true →
      Complete Same state recs N (epoch h.bounds a.aud a.covers) a)

/-- The epoch is the same at any slot from the last entry on. -/
theorem epoch_same {bounds : List (Announcements.Boundary Aud)} {A : Aud} {s t : Nat}
    (hs : boundsAtMost bounds A s = true) (ht : boundsAtMost bounds A t = true) :
    epoch bounds A s = epoch bounds A t := by
  have eq : (bounds.find? fun b => b.named.aud == A && decide (b.entry ≤ s)) =
      bounds.find? fun b => b.named.aud == A && decide (b.entry ≤ t) := by
    rw [boundsAtMost_iff] at hs ht
    induction bounds with
    | nil => rfl
    | cons b rest ih =>
      by_cases ha : b.named.aud = A
      · simp [ha, hs b List.mem_cons_self ha, ht b List.mem_cons_self ha]
      · simp only [List.find?_cons, beq_eq_false_iff_ne.mpr ha, Bool.false_and]
        exact ih (fun x m => hs x (List.mem_cons_of_mem _ m))
          fun x m => ht x (List.mem_cons_of_mem _ m)
  simp [epoch, eq]

/-- A usable preparation is the one the last raise or reset names. -/
theorem epoch_of_named {h : History Aud} {t : Nat} (good : Good h t) {r : Announcement Aud}
    (mem : r ∈ h.anns) (use : usable h.bounds r = true) (prep : r.purpose ≠ .ordinary) {s : Nat}
    (all : boundsAtMost h.bounds r.aud s = true) : epoch h.bounds r.aud s = r.slot := by
  obtain ⟨within, named⟩ := usable_iff.mp use
  obtain ⟨b, hb, same⟩ := named.resolve_left prep
  have bs := good.sound.named b hb
  have eq := slot_inj good.sound.ordered bs.1 mem same
  rw [boundsAtMost_iff] at all
  have lt := good.sound.below r mem
  cases found : h.bounds.find? fun b => b.named.aud == r.aud && decide (b.entry ≤ s) with
  | none =>
    have := List.find?_eq_none.mp found b hb
    simp [eq, all b hb (by rw [eq])] at this
  | some c =>
    simp only [epoch, found, Option.map_some, Option.getD_some]
    have hc := List.mem_of_find?_eq_some found
    have ca := List.find?_some found
    simp only [Bool.and_eq_true, beq_iff_eq, decide_eq_true_eq] at ca
    rcases within c hc ca.1 with le | same'
    · exfalso
      have older : ∀ {l : List (Announcements.Boundary Aud)},
          (l.Pairwise fun newer older => older.entry < newer.entry) → ∀ {p : Announcements.Boundary Aud → Bool},
          l.find? p = some c → ∀ x ∈ l, p x = true → x.entry ≤ c.entry := by
        intro l
        induction l with
        | nil => intro _ _ f; simp at f
        | cons y rest ih =>
          intro ord p f x hx px
          rw [List.pairwise_cons] at ord
          by_cases py : p y = true
          · simp only [List.find?_cons, py, Option.some.injEq] at f
            subst f
            rcases List.mem_cons.mp hx with rfl | hx
            · exact Nat.le_refl _
            · exact Nat.le_of_lt (ord.1 x hx)
          · simp only [List.find?_cons, py] at f
            rcases List.mem_cons.mp hx with rfl | hx
            · exact absurd px py
            · exact ih ord.2 f x hx px
      have := older good.newestFirst found b hb (by simp [eq, all b hb (by rw [eq])])
      have := bs.2
      omega
    · exact same'

theorem newest_complete {h : History Aud} {t : Nat} (good : Good h t)
    (all : AllComplete Same state recs N h) {A : Aud} {r : Announcement Aud}
    (found : newest h A = some r) {s : Nat} (reach : boundsAtMost h.bounds A s = true) :
    r.aud = A ∧ Complete Same state recs N (epoch h.bounds A s) r := by
  have mem := List.mem_of_find?_eq_some found
  have ok := List.find?_some found
  simp only [Bool.and_eq_true, beq_iff_eq] at ok
  obtain ⟨rfl, use⟩ := ok
  refine ⟨rfl, ?_⟩
  by_cases ord : r.purpose = .ordinary
  · have within : boundsAtMost h.bounds r.aud r.covers = true := by
      refine boundsAtMost_iff.mpr fun b hb ba => ?_
      refine ((usable_iff.mp use).1 b hb ba).resolve_right fun same => ?_
      exact good.prep b hb (slot_inj good.sound.ordered (good.sound.named b hb).1 mem same ▸ ord)
    rw [epoch_same reach within]
    exact (all r mem).2 ord within
  · rw [epoch_of_named good mem use ord reach]
    exact (all r mem).1 ord

theorem complete_step {h : History Aud} {e : Announcements.Entry Aud} (good : Good h e.slot)
    (all : AllComplete Same state recs N h)
    (wrote : ∀ a, e = .announce a → fits N h a = true → accepts C h a = true →
      Wrote Same state recs N h a) :
    AllComplete Same state recs N (step N C h e) := by
  cases e with
  | activate x =>
    simp only [step, Announcements.step]
    split
    · rename_i b act
      obtain ⟨r, find, _, rfl⟩ := activation_spec act
      intro a ma
      refine ⟨(all a ma).1, fun ord within => ?_⟩
      rw [boundsAtMost_iff] at within
      have low := good.sound.below a ma
      have slot : a.slot < x.slot := good.below.1 a ma
      by_cases aud : r.aud = a.aud
      · have : x.slot ≤ a.covers := within _ List.mem_cons_self aud
        omega
      · have := (all a ma).2 ord (boundsAtMost_iff.mpr fun b hb =>
          within b (List.mem_cons_of_mem _ hb))
        simpa [epoch, aud] using this
    · exact all
  | announce a =>
    simp only [step, Announcements.step]
    split
    · rename_i fit
      split
      · rename_i ok
        intro p mp
        rcases List.mem_cons.mp mp with rfl | mp
        · have w := wrote p rfl fit ok
          have sp : spans (N.files p) p.covers = true := by
            simp only [fits, Bool.and_eq_true] at fit; exact fit.1
          refine ⟨fun prep => ⟨sp, fun f mf => ?_⟩, fun ord within => ⟨sp, fun f mf => ?_⟩⟩
          · have := w f mf (.inr prep)
            simpa [prep] using this
          · by_cases old : f ∈ newestFiles N h p.aud
            · cases found : newest h p.aud with
              | none => simp [newestFiles, found] at old
              | some r =>
                simp only [newestFiles, found, Option.map_some, Option.getD_some] at old
                obtain ⟨ra, _, honest⟩ := newest_complete Same state recs good all found within
                exact ra ▸ honest f old
            · have := w f mf (.inl old)
              simp only [ord, ite_true] at this
              simp only [fits, Bool.and_eq_true, ord, beq_self_eq_true, ite_true,
                List.all_eq_true] at fit
              have rule := fit.2 f mf
              simp only [Bool.or_eq_true, List.contains_iff_mem, old, false_or, Bool.and_eq_true] at rule
              rwa [epoch_same rule.2 within] at this
        · exact all p mp
      · exact all
    · exact all

/-- **A load of an announcement that a device may load gives one epoch's
records at the coverage.** For each accepted announcement, the device wrote its
own files from its own tables (`Wrote`). Whichever devices
wrote the files, and whether they wrote them before or after a raise, a key gets
the record that its audience's current epoch has at the announcement's coverage,
and a key that no file has is as at the epoch's start. -/
theorem load_gives_epoch (refl : ∀ x, Same x x)
    (trans : ∀ {x y z}, Same x y → Same y z → Same x z) {es : List (Announcements.Entry Aud)}
    (inc : Increasing es)
    (wrote : ∀ before a after, es = before ++ .announce a :: after →
      fits N (full N C before) a = true → accepts C (full N C before) a = true →
        Wrote Same state recs N (full N C before) a)
    {A : Aud} {r : Announcement Aud} (found : newest (full N C es) A = some r) {s : Nat}
    (reach : boundsAtMost (full N C es).bounds A s = true) (k : Key) :
    let e := epoch (full N C es).bounds A s
    let files := (N.files r).map (stored recs)
    (∀ f x, SnapshotFiles.Furthest files k f x → Same x (state A e r.covers k)) ∧
      ((∀ f ∈ files, f.recs k = none) → Same (state A e 0 k) (state A e r.covers k)) := by
  have complete : ∀ es : List (Announcements.Entry Aud), Increasing es →
      (∀ before a after, es = before ++ .announce a :: after →
        fits N (full N C before) a = true → accepts C (full N C before) a = true →
          Wrote Same state recs N (full N C before) a) →
      AllComplete Same state recs N (full N C es) := by
    intro es
    induction es using snoc_induction with
    | nil => intro _ _ a m; simp [full, History.empty] at m
    | snoc es e ih =>
      intro inc wrote
      obtain ⟨inc', _, cross⟩ := List.pairwise_append.mp inc
      rw [full_snoc]
      refine complete_step Same state recs (good_full inc' fun x m => cross x m e (by simp))
        (ih inc' fun before a after eq => wrote before a (after ++ [e]) (by simp [eq])) ?_
      rintro a rfl
      exact wrote es a [] rfl
  obtain ⟨t, lt⟩ := bounded es
  have good : Good (full N C es) t := good_full inc lt
  obtain ⟨rfl, sp, honest⟩ := newest_complete Same state recs good (complete es inc wrote) found reach
  obtain ⟨top, cover⟩ := spans_iff.mp sp
  have honest' : ∀ f ∈ (N.files r).map (stored recs),
      SnapshotFiles.Honest Same (state r.aud (epoch (full N C es).bounds r.aud s)) f := by
    intro f m
    obtain ⟨g, mg, rfl⟩ := List.mem_map.mp m
    exact honest g mg
  have covers : SnapshotFiles.Covers ((N.files r).map (stored recs)) r.covers := by
    refine ⟨fun f m => ?_, fun s lt => ?_⟩
    · obtain ⟨g, mg, rfl⟩ := List.mem_map.mp m
      exact top g mg
    · obtain ⟨g, mg, x⟩ := cover s lt
      exact ⟨stored recs g, List.mem_map_of_mem mg, x⟩
  exact ⟨fun f x pick => SnapshotFiles.load_is_state refl trans honest' covers pick,
    SnapshotFiles.absent_is_start refl trans honest' covers⟩

end Content

/-! ## Why files record each raise's answer -/

/-- A reset's preparation at slot 50 covers 48, and an ordinary one at slot 110
covers 108. -/
def prepAt50 : Announcement Nat := ⟨50, 0, 48, .reset, 7⟩
def ordinaryAt110 : Announcement Nat := ⟨110, 0, 108, .ordinary, 8⟩
def ordinaryAt130 : Announcement Nat := ⟨130, 0, 125, .ordinary, 9⟩

/-- **A loader that judges a reset again can get another answer.** The reset
entry at slot 120 names the preparation at 50 and is refused, since the ordinary
one at 110 covers more. Later a device forgets both. A file written before that
has the preparation, and one written after it lacks the ordinary one, so a
loader of the two files has the preparation alone. With only that announcement
the reset would apply. So a file has each entry's answer, and a loader takes it
(`Reaches.load`). -/
theorem judging_again_differs :
    (activation openChecks ⟨[ordinaryAt110, prepAt50], []⟩ ⟨120, 50, .reset⟩).isSome = false ∧
    forgettable 126 [] [] ⟨[ordinaryAt130, ordinaryAt110, prepAt50], []⟩ prepAt50 = true ∧
    forgettable 126 [] [] ⟨[ordinaryAt130, ordinaryAt110, prepAt50], []⟩ ordinaryAt110 = true ∧
    (activation openChecks ⟨[prepAt50], []⟩ ⟨120, 50, .reset⟩).isSome = true := by
  decide

end CovenSequence.SnapshotNames
