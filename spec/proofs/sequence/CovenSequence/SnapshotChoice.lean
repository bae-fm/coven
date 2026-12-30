import CovenSequence.SnapshotNames

/-!
# Which files a device names, and which it deletes

An approved storage design, whose rule of deletion coven implements. Coven
writes one whole file for each snapshot, and doesn't choose files.

A device that takes a snapshot writes one file. It announces that file together
with those of the newest announcement whose slots aren't inside it (`choose`).
`choose_announced` shows that the announcement is accepted, `keeps_whole` that the
set's whole file never ends earlier than the last set's, which is what the marks
of `ChangedRows` need.

A device deletes a file of its own when each announcement that names it is
`Past`: another usable one has replaced it, the floor names a later one of the
audience if it is ordinary, and no raise, reset or rebuild still reads it. An announcement stays in
a device's history long after that, so `SnapshotNames.deleted`, which asks that no
announcement in the history names the file, would keep files much longer.
`past_stays_unread` shows that no later load reads such a file.

The floor has to name a later one because a floor write can land long after its
device chose the names. It replaces the floor that its device had read, so it
fails once the floor has changed.
-/

namespace CovenSequence.SnapshotChoice

open Announcements SnapshotNames

/-! ## Choosing the files -/

/-- The slots of `g` are among those of `f`. -/
def inside (g f : FileName) : Bool := decide (f.after ≤ g.after) && decide (g.through ≤ f.through)

/-- The new file `f` with those of `fs` that aren't inside it. -/
def choose (f : FileName) (fs : List FileName) : List FileName :=
  f :: fs.filter fun g => !inside g f

theorem mem_choose {f g : FileName} {fs : List FileName} :
    g ∈ choose f fs ↔ g = f ∨ (g ∈ fs ∧ inside g f = false) := by
  simp [choose]

theorem choose_covers {f g : FileName} {fs : List FileName} (mem : g ∈ fs) :
    ∃ x ∈ choose f fs, x.after ≤ g.after ∧ g.through ≤ x.through := by
  cases is : inside g f with
  | true =>
    simp only [inside, Bool.and_eq_true, decide_eq_true_eq] at is
    exact ⟨f, mem_choose.mpr (.inl rfl), is⟩
  | false => exact ⟨g, mem_choose.mpr (.inr ⟨mem, is⟩), Nat.le_refl _, Nat.le_refl _⟩

/-- **The chosen files are a complete snapshot**, whichever slot the new file
starts after, as long as the files before it reach that slot. -/
theorem choose_spans {f : FileName} {fs : List FileName} {n : Nat}
    (complete : spans fs n = true) (start : f.after ≤ n) :
    spans (choose f fs) (max n f.through) = true := by
  obtain ⟨within, all⟩ := spans_iff.mp complete
  refine spans_iff.mpr ⟨fun g m => ?_, fun s lt => ?_⟩
  · rcases mem_choose.mp m with rfl | ⟨m, _⟩
    · omega
    · have := within g m; omega
  · by_cases old : s < n
    · obtain ⟨g, m, ga, gb⟩ := all s old
      obtain ⟨x, mx, la, lb⟩ := choose_covers (f := f) m
      exact ⟨x, mx, by omega, by omega⟩
    · exact ⟨f, mem_choose.mpr (.inl rfl), by omega, by omega⟩

/-- **The whole file never ends earlier.** -/
theorem keeps_whole {f w : FileName} {fs : List FileName} (mem : w ∈ fs) (whole : w.after = 0) :
    ∃ x ∈ choose f fs, x.after = 0 ∧ w.through ≤ x.through := by
  obtain ⟨x, m, la, lb⟩ := choose_covers (f := f) mem
  exact ⟨x, m, by omega, lb⟩

variable {Aud : Type} [DecidableEq Aud] {N : Naming Aud} {C : Checks Aud} {R : Circles Aud}

/-- **The chosen files are announced**, also after another device's announcement
overtook this one's: the device chooses again from the newest one's files. -/
theorem choose_announced {h : History Aud} {a : Announcement Aud} {n : Nat} {f : FileName}
    (files : N.files a = choose f (newestFiles N h a.aud))
    (complete : spans (newestFiles N h a.aud) n = true) (start : f.after ≤ n)
    (covers : a.covers = max n f.through) (ordinary : a.purpose = .ordinary)
    (own : f.writer = N.author a) (part : f.whole = false)
    (epoch : boundsAtMost h.bounds a.aud f.through = true) (later : a.covers < a.slot)
    (most : coverAtMost h.anns a.aud a.covers = true)
    (allowed : C.allowed h.bounds a = true) :
    a ∈ (SnapshotNames.step N C h (.announce a)).anns := by
  have spanned := spans_iff.mp (choose_spans complete start)
  refine announce_again complete ordinary (fun g m => ?_) (fun g m => ?_) (fun g m => ?_)
    (fun s ge lt => ?_) later most ?_ allowed
  · rw [files] at m
    rcases mem_choose.mp m with rfl | ⟨m, _⟩
    · exact .inr ⟨own, part, epoch⟩
    · exact .inl m
  · rw [files]; exact choose_covers m
  · rw [files] at m; rw [covers]; exact spanned.1 g m
  · rw [files]
    exact ⟨f, mem_choose.mpr (.inl rfl), by omega, by omega⟩
  · rw [boundsAtMost_iff] at epoch ⊢
    intro b hb ba
    have := epoch b hb ba
    omega

/-! ## Deleting a file that replaced announcements still name -/

/-- What a device checks of an announcement `r` that names one of its files.
`F` is what the floor names, for each audience. -/
structure Past (F : Aud → Announcement Aud) (R : Circles Aud) (live : List Nat) (h : History Aud)
    (r : Announcement Aud) : Prop where
  /-- A later announcement is usable, or a raise or reset past `r`'s coverage
  names another one, so that `r` is usable no more. Or `r` is a raise's or
  reset's that no entry names, and the operation that would name it has ended. -/
  replaced : (∃ o ∈ h.anns, o.aud = r.aud ∧ r.slot < o.slot ∧ usable h.bounds o = true) ∨
    (∃ b ∈ h.bounds, b.named.aud = r.aud ∧ r.covers < b.entry ∧ b.named.slot ≠ r.slot) ∨
    (r.purpose ≠ .ordinary ∧ ∀ b ∈ h.bounds, b.named.slot ≠ r.slot)
  /-- A floor names ordinary announcements alone. -/
  floor : r.purpose = .ordinary → r.slot < (F r.aud).slot
  named : F r.aud ∈ h.anns ∧ (F r.aud).aud = r.aud ∧ (F r.aud).purpose = .ordinary
  /-- The floor covers each raise or reset that names `r`. -/
  replayed : ∀ b ∈ h.bounds, b.named.slot = r.slot → b.entry ≤ (F r.aud).covers
  unbuilt : ∀ v ∈ live, starts R v r = true → ∃ o ∈ h.anns, starts R v o = true ∧ r.slot < o.slot
  /-- What a rebuild starts from covers each raise or reset that names `r`. -/
  rebuilt : ∀ v ∈ live, r.aud = R.store → ∀ b ∈ h.bounds, b.named.slot = r.slot →
    ∃ q ∈ h.anns, starts R v q = true ∧ b.entry ≤ q.covers

/-- No open operation of `f`'s writer names it: the device announces the file in
none of these entries, and activates no announcement that names it. -/
structure Closed (N : Naming Aud) (C : Checks Aud) (f : FileName)
    (es : List (Announcements.Entry Aud)) : Prop where
  released : Released N C f es
  inactive : ∀ x, Announcements.Entry.activate x ∈ es → ∀ r, f ∈ N.files r → r.slot = x.named →
    ∀ bounds, C.permitted bounds x r = false

def AllPast (N : Naming Aud) (F : Aud → Announcement Aud) (R : Circles Aud) (live : List Nat)
    (h : History Aud) (f : FileName) : Prop :=
  ∀ r ∈ h.anns, f ∈ N.files r → Past F R live h r

/-- A replaced announcement isn't the newest usable one. -/
theorem past_not_newest {F : Aud → Announcement Aud} {live : List Nat} {h : History Aud} {s : Nat}
    (good : SnapshotNames.Good h s) {A : Aud} {r : Announcement Aud} (found : newest h A = some r) :
    ¬ Past F R live h r := by
  intro past
  have ok := List.find?_some found
  simp only [Bool.and_eq_true, beq_iff_eq] at ok
  rcases past.replaced with ⟨o, ho, oa, os, use⟩ | ⟨b, hb, ba, lt, other⟩ | ⟨prep, unnamed⟩
  · have := find_newest good.sound.ordered found o ho (by simp [oa, ok.1, use])
    omega
  · rcases (usable_iff.mp ok.2).1 b hb ba with le | same
    · omega
    · exact other same
  · obtain ⟨b, hb, same⟩ := (usable_iff.mp ok.2).2.resolve_left prep
    exact unnamed b hb same

/-- No entry of `es` activates `r`: no open operation of its writer names it. -/
def Unactivated (C : Checks Aud) (r : Announcement Aud) (es : List (Announcements.Entry Aud)) :
    Prop :=
  ∀ x, Announcements.Entry.activate x ∈ es → r.slot = x.named → ∀ bounds, C.permitted bounds x r = false

omit [DecidableEq Aud] in
theorem Closed.unactivated {f : FileName} {es : List (Announcements.Entry Aud)}
    (closed : Closed N C f es) {r : Announcement Aud} (has : f ∈ N.files r) : Unactivated C r es :=
  fun x mem same => closed.inactive x mem r has same

/-- **A past announcement stays past**, whatever the next entry is. -/
theorem past_stays {F : Aud → Announcement Aud} {live live' : List Nat} {h : History Aud}
    {e : Announcements.Entry Aud} (good : SnapshotNames.Good h e.slot)
    (arise : ∀ v ∈ live', v ∈ live ∨ ∀ a ∈ h.anns, a.aud = R.store → a.purpose = .ordinary →
      R.version a ≤ v)
    {r : Announcement Aud} (old : r ∈ h.anns) (p : Past F R live h r)
    (unactivated : Unactivated C r [e]) : Past F R live' (SnapshotNames.step N C h e) r := by
  have mono := step_anns_mono (N := N) (C := C) h e
  -- What holds of the circles stays with the entry, given the raises and resets that name `r`.
  have circles : (∀ v ∈ live', starts R v r = true →
        ∃ o ∈ (SnapshotNames.step N C h e).anns, starts R v o = true ∧ r.slot < o.slot) ∧
      ∀ v ∈ live', r.aud = R.store → ∀ b ∈ h.bounds, b.named.slot = r.slot →
        ∃ q ∈ (SnapshotNames.step N C h e).anns, starts R v q = true ∧ b.entry ≤ q.covers := by
    have floorStarts : ∀ v, (∀ a ∈ h.anns, a.aud = R.store → a.purpose = .ordinary →
        R.version a ≤ v) → r.aud = R.store → starts R v (F r.aud) = true := by
      intro v low ra
      obtain ⟨m, fa, fo⟩ := p.named
      have fs : (F r.aud).aud = R.store := fa.trans ra
      simp [starts, fs, fo, low _ m fs fo]
    refine ⟨fun v hv is => ?_, fun v hv ra b hb same => ?_⟩
    · rcases arise v hv with old | low
      · obtain ⟨o, ho, x⟩ := p.unbuilt v old is
        exact ⟨o, mono o ho, x⟩
      · have ra : r.aud = R.store := by
          simp only [starts, Bool.and_eq_true, beq_iff_eq] at is; exact is.1.1
        have ordinary : r.purpose = .ordinary := by
          simp only [starts, Bool.and_eq_true, beq_iff_eq] at is; exact is.1.2
        exact ⟨F r.aud, mono _ p.named.1, floorStarts v low ra, p.floor ordinary⟩
    · rcases arise v hv with old | low
      · obtain ⟨q, hq, x⟩ := p.rebuilt v old ra b hb same
        exact ⟨q, mono q hq, x⟩
      · exact ⟨F r.aud, mono _ p.named.1, floorStarts v low ra, p.replayed b hb same⟩
  obtain ⟨un, re⟩ := circles
  rcases step_cases (N := N) (C := C) h e with eq | eq
  · rw [eq] at un re ⊢
    exact ⟨p.replaced, p.floor, p.named, p.replayed, un, re⟩
  cases e with
  | announce a =>
    have bounds : (SnapshotNames.step N C h (.announce a)).bounds = h.bounds := by
      rw [eq]; simp only [Announcements.step]; split <;> rfl
    refine ⟨?_, p.floor, p.named.imp_left (mono _), bounds ▸ p.replayed, un, bounds ▸ re⟩
    rw [bounds]
    exact p.replaced.imp_left fun ⟨o, ho, x⟩ => ⟨o, mono o ho, x⟩
  | activate x =>
    rw [eq] at un re ⊢
    simp only [Announcements.step] at un re ⊢
    split at un
    · rename_i b act
      simp only [act] at re ⊢
      obtain ⟨r', find, act', rfl⟩ := activation_spec act
      have at_ := (named_spec find).2
      have rows := (named_spec find).1
      -- The entry names another announcement than `r`.
      have other : r'.slot ≠ r.slot := by
        intro same
        have is := slot_inj good.sound.ordered rows old same
        subst is
        have no := unactivated x (by simp) at_ h.bounds
        simp [activates, no] at act'
      have bound : ∀ b ∈ (⟨x.slot, r'⟩ : Announcements.Boundary Aud) :: h.bounds,
          b.named.slot = r.slot → b ∈ h.bounds := by
        intro b hb same
        rcases List.mem_cons.mp hb with rfl | hb
        · exact absurd same other
        · exact hb
      refine ⟨?_, p.floor, p.named, fun b hb same => p.replayed b (bound b hb same) same, un,
        fun v hv ra b hb same => re v hv ra b (bound b hb same) same⟩
      by_cases aud : r'.aud = r.aud
      · refine .inr (.inl ⟨_, List.mem_cons_self, aud, ?_, other⟩)
        have := good.sound.below r old
        have : r.slot < x.slot := good.below.1 r old
        show r.covers < x.slot
        omega
      · refine p.replaced.imp (fun ⟨o, ho, oa, os, use⟩ => ⟨o, ho, oa, os, ?_⟩)
          (Or.imp (fun ⟨b, hb, x⟩ => ⟨b, List.mem_cons_of_mem _ hb, x⟩)
            fun ⟨prep, un⟩ => ⟨prep, fun b hb same => un b (bound b hb same) same⟩)
        obtain ⟨within, named⟩ := usable_iff.mp use
        refine usable_iff.mpr ⟨fun b hb ba => ?_, named.imp_right fun ⟨b, hb, x⟩ =>
          ⟨b, List.mem_cons_of_mem _ hb, x⟩⟩
        rcases List.mem_cons.mp hb with rfl | hb
        · exact absurd (ba.trans oa) aud
        · exact within b hb ba
    · rename_i act
      simp only [act] at re ⊢
      exact ⟨p.replaced, p.floor, p.named, p.replayed, un, re⟩

theorem past_step {F : Aud → Announcement Aud} {live live' : List Nat} {h : History Aud}
    {e : Announcements.Entry Aud} (good : SnapshotNames.Good h e.slot)
    (arise : ∀ v ∈ live', v ∈ live ∨ ∀ a ∈ h.anns, a.aud = R.store → a.purpose = .ordinary →
      R.version a ≤ v)
    {f : FileName} (past : AllPast N F R live h f) (closed : Closed N C f [e]) :
    AllPast N F R live' (SnapshotNames.step N C h e) f := by
  intro r hr has
  by_cases old : r ∈ h.anns
  · exact past_stays good arise old (past r old has) (closed.unactivated has)
  · -- A new announcement names no such file.
    exfalso
    cases e with
    | activate x =>
      simp only [SnapshotNames.step, Announcements.step] at hr
      split at hr <;> exact old hr
    | announce a =>
      simp only [SnapshotNames.step, Announcements.step] at hr
      split at hr
      · rename_i fit
        split at hr
        · rename_i ok
          rcases List.mem_cons.mp hr with rfl | hr
          · rcases files_from fit has with m | own
            · cases found : newest h r.aud with
              | none => simp [newestFiles, found] at m
              | some n =>
                simp only [newestFiles, found, Option.map_some, Option.getD_some] at m
                exact past_not_newest good found (past n (List.mem_of_find?_eq_some found) m)
            · have no := closed.released r (by simp) own.symm has h.bounds
              simp [accepts, no] at ok
          · exact old hr
        · exact old hr
      · exact old hr

/-- A device's own history and the one that has everything say the same of an
announcement that the device has. -/
theorem past_keeps {F : Aud → Announcement Aud} {live : List Nat} {first : Nat}
    {h g : History Aud} (keeps : Keeps first R live h g) {r : Announcement Aud}
    (p : Past F R live h r) : Past F R live g r := by
  refine ⟨?_, p.floor, p.named.imp_left (keeps.sub.subset ·), keeps.bounds ▸ p.replayed,
    fun v hv is => ?_, fun v hv ra b hb same => ?_⟩
  · rw [← keeps.bounds]
    exact p.replaced.imp_left fun ⟨o, ho, x⟩ => ⟨o, keeps.sub.subset ho, x⟩
  · obtain ⟨o, ho, x⟩ := p.unbuilt v hv is
    exact ⟨o, keeps.sub.subset ho, x⟩
  · obtain ⟨q, hq, x⟩ := p.rebuilt v hv ra b (keeps.bounds ▸ hb) same
    exact ⟨q, keeps.sub.subset hq, x⟩

/-- What the device sees of its own history says the same of the history that
has everything: an announcement that it forgot, or never got, is past too. -/
theorem past_full {F : Aud → Announcement Aud} {live : List Nat} {first s : Nat}
    {h g : History Aud} (keeps : Keeps first R live h g) (good : SnapshotNames.Good g s)
    {f : FileName} (past : AllPast N F R live h f)
    (floor : ∀ r ∈ g.anns, r.slot < first →
      F r.aud ∈ h.anns ∧ (F r.aud).aud = r.aud ∧ (F r.aud).purpose = .ordinary ∧
        first ≤ (F r.aud).slot) : AllPast N F R live g f := by
  intro r hr has
  by_cases mem : r ∈ h.anns
  · exact past_keeps keeps (past r mem has)
  · have gone := keeps.gone r hr mem
    obtain ⟨fm, fa, fo, le⟩ := floor r hr gone.below
    refine ⟨?_, fun _ => Nat.lt_of_lt_of_le gone.below le, ⟨keeps.sub.subset fm, fa, fo⟩,
      fun b hb same => absurd same (gone.unnamed b hb), gone.unbuilt,
      fun _ _ _ b hb same => absurd same (gone.unnamed b hb)⟩
    obtain ⟨o, ho, oa, op, os⟩ := gone.newer
    have more := good.sound.monotone o ho r hr oa.symm os
    cases use : usable g.bounds o with
    | true => exact .inl ⟨o, ho, oa, os, use⟩
    | false =>
      refine .inr (.inl (Classical.byContradiction fun none' => ?_))
      have : usable g.bounds o = true := usable_iff.mpr ⟨fun b hb ba => ?_, .inl op⟩
      · simp [this] at use
      · by_cases le : b.entry ≤ o.covers
        · exact .inl le
        · exact absurd ⟨b, hb, ba.trans oa, by omega, gone.unnamed b hb⟩ none'

/-- No load that starts from the history `g` reads `r`: it is
- no newest usable announcement;
- none that a floor names which names `F`'s announcements or later ones, nor that
  of a raise or reset past what such a floor covers, which a load of the floor's
  snapshot reads next;
- none that a circle is rebuilt from, nor that of a raise or reset of the store
  past its coverage. -/
def Unloaded (F : Aud → Announcement Aud) (R : Circles Aud) (live : List Nat) (g : History Aud)
    (r : Announcement Aud) : Prop :=
  (∀ A, newest g A ≠ some r) ∧
    (∀ n ∈ g.anns, n.purpose = .ordinary → (F n.aud).slot ≤ n.slot → n ≠ r ∧
      ∀ b ∈ g.bounds, b.named.aud = n.aud → n.covers < b.entry → b.named ≠ r) ∧
    ∀ v ∈ live, ∀ q, g.anns.find? (starts R v) = some q → q ≠ r ∧
      ∀ b ∈ g.bounds, b.named.aud = R.store → q.covers < b.entry → b.named ≠ r

theorem past_unloaded {F : Aud → Announcement Aud} {live : List Nat} {g : History Aud} {s : Nat}
    (good : SnapshotNames.Good g s) {r : Announcement Aud} (p : Past F R live g r) :
    Unloaded F R live g r := by
  refine ⟨fun A found => past_not_newest good found p,
    fun n hn ord le => ⟨?_, fun b hb ba lt => ?_⟩, fun v hv q found => ⟨?_, fun b hb ba lt => ?_⟩⟩
  · rintro rfl
    have := p.floor ord
    omega
  · rintro rfl
    have := p.replayed b hb rfl
    obtain ⟨m, fa, _⟩ := p.named
    rw [ba] at this m fa
    by_cases same : (F n.aud).slot = n.slot
    · rw [slot_inj good.sound.ordered m hn same] at this; omega
    · have := good.sound.monotone n hn _ m fa (by omega)
      omega
  · rintro rfl
    obtain ⟨o, ho, is, os⟩ := p.unbuilt v hv (List.find?_some found)
    have := find_newest good.sound.ordered found o ho is
    omega
  · rintro rfl
    obtain ⟨o, ho, is, le⟩ := p.rebuilt v hv ba b hb rfl
    have hq := List.mem_of_find?_eq_some found
    have after := find_newest good.sound.ordered found o ho is
    have oa : o.aud = q.aud := by
      have iq := List.find?_some found
      simp only [starts, Bool.and_eq_true, beq_iff_eq] at is iq
      exact is.1.1.trans iq.1.1.symm
    by_cases same : o.slot = q.slot
    · rw [slot_inj good.sound.ordered ho hq same] at le; omega
    · have := good.sound.monotone q hq o ho oa (by omega)
      omega

/-- **No later load starts from an announcement that is past**, also when a later
one names its files. So the names in its files hold back no app file that
nothing else names (§17.10). `h` is the device's history when it finds `r` past,
and `F` are the current floor's announcements. -/
theorem past_stays_unloaded {live : List (Announcements.Entry Aud) → List Nat} {first : Nat}
    {read rest : List (Announcements.Entry Aud)} {h : History Aud} {F : Aud → Announcement Aud}
    (reaches : Reaches N C R first read h) (inc : Increasing (read ++ rest))
    (reached : Reached N C R live (read ++ rest)) {r : Announcement Aud} (mem : r ∈ h.anns)
    (past : Past F R (live read) h r) (unactivated : Unactivated C r rest) :
    Unloaded F R (live (read ++ rest)) (full N C (read ++ rest)) r := by
  have keeps := reaches_keeps reaches (increasing_prefix inc rfl) reached.prefix
  have all : r ∈ (full N C (read ++ rest)).anns ∧
      Past F R (live (read ++ rest)) (full N C (read ++ rest)) r :=
    (later (es := read ++ rest)
      (P := fun es => (∃ more, es = read ++ more) ∧ r ∈ (full N C es).anns ∧
        Past F R (live es) (full N C es) r)
      (by
        rintro done e tail eq ⟨⟨more, rfl⟩, m, p⟩
        refine ⟨⟨more ++ [e], by simp⟩, ?_⟩
        rw [full_snoc]
        have mem : e ∈ rest := by
          rw [List.append_assoc] at eq
          rw [List.append_cancel_left eq]
          simp
        refine ⟨step_anns_mono _ e r m, past_stays (good_at inc eq) (reached.enter _ e tail eq) m p
          fun x mx => unactivated x ?_⟩
        rwa [List.mem_singleton.mp mx])
      rest read rfl ⟨⟨[], by simp⟩, keeps.sub.subset mem, past_keeps keeps past⟩).2
  obtain ⟨t, below⟩ := bounded (read ++ rest)
  exact past_unloaded (good_full inc below) all.2

/-- **No later load reads a file that a device deleted.** `h` is the device's
history when it deletes `f`, and `first` and `F` are the current floor's. After
any later entries, `f` is in
- no newest usable announcement;
- no ordinary announcement that a floor names, now or later: a floor write
  replaces the floor that its device had read, so it names the same announcement
  as this floor or a later one. Nor is `f` in the announcement of a raise or reset
  past what such a floor covers, which a load of the floor's snapshot reads next;
- no announcement that a circle is rebuilt from, nor that of a raise or reset of
  the store past its coverage. -/
theorem past_stays_unread {live : List (Announcements.Entry Aud) → List Nat} {first : Nat}
    {read rest : List (Announcements.Entry Aud)} {h : History Aud} {F : Aud → Announcement Aud}
    (reaches : Reaches N C R first read h) (inc : Increasing (read ++ rest))
    (reached : Reached N C R live (read ++ rest)) {f : FileName}
    (past : AllPast N F R (live read) h f)
    (floor : ∀ r ∈ (full N C read).anns, r.slot < first →
      F r.aud ∈ h.anns ∧ (F r.aud).aud = r.aud ∧ (F r.aud).purpose = .ordinary ∧
        first ≤ (F r.aud).slot)
    (closed : Closed N C f rest) :
    let g := full N C (read ++ rest)
    (∀ A r, newest g A = some r → f ∉ N.files r) ∧
      (∀ n ∈ g.anns, n.purpose = .ordinary → (F n.aud).slot ≤ n.slot → f ∉ N.files n ∧
        ∀ b ∈ g.bounds, b.named.aud = n.aud → n.covers < b.entry → f ∉ N.files b.named) ∧
      ∀ v ∈ live (read ++ rest), ∀ q, g.anns.find? (starts R v) = some q → f ∉ N.files q ∧
        ∀ b ∈ g.bounds, b.named.aud = R.store → q.covers < b.entry → f ∉ N.files b.named := by
  intro g
  obtain ⟨s, lt⟩ := bounded read
  have inc' := increasing_prefix inc rfl
  have here : AllPast N F R (live read) (full N C read) f :=
    past_full (reaches_keeps reaches inc' reached.prefix) (good_full inc' lt) past floor
  have all : AllPast N F R (live (read ++ rest)) g f :=
    (later (es := read ++ rest)
      (P := fun es => (∃ more, es = read ++ more) ∧ AllPast N F R (live es) (full N C es) f)
      (by
        rintro done e tail eq ⟨⟨more, rfl⟩, p⟩
        refine ⟨⟨more ++ [e], by simp⟩, ?_⟩
        rw [full_snoc]
        have mem : e ∈ rest := by
          rw [List.append_assoc] at eq
          rw [List.append_cancel_left eq]
          simp
        refine past_step (good_at inc eq) (reached.enter _ e tail eq) p
          ⟨fun a ma => closed.released a ?_, fun x mx => closed.inactive x ?_⟩
        · rwa [List.mem_singleton.mp ma]
        · rwa [List.mem_singleton.mp mx])
      rest read rfl ⟨⟨[], by simp⟩, here⟩).2
  obtain ⟨t, below⟩ := bounded (read ++ rest)
  have good : SnapshotNames.Good g t := good_full inc below
  have none' : ∀ r ∈ g.anns, f ∈ N.files r → Unloaded F R (live (read ++ rest)) g r :=
    fun r hr has => past_unloaded good (all r hr has)
  refine ⟨fun A r found has => (none' r (List.mem_of_find?_eq_some found) has).1 A found,
    fun n hn ord le => ⟨fun has => ((none' n hn has).2.1 n hn ord le).1 rfl,
      fun b hb ba lt has =>
        ((none' b.named (good.sound.named b hb).1 has).2.1 n hn ord le).2 b hb ba lt rfl⟩,
    fun v hv q found => ⟨fun has =>
        ((none' q (List.mem_of_find?_eq_some found) has).2.2 v hv q found).1 rfl,
      fun b hb ba lt has =>
        ((none' b.named (good.sound.named b hb).1 has).2.2 v hv q found).2 b hb ba lt rfl⟩⟩

end CovenSequence.SnapshotChoice
