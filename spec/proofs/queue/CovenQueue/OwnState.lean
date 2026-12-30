import CovenQueue.AudienceState

/-!
# Verdicts across a device's own state

A device that ran a breaking migration keeps its own state of an audience until
it loads the shared one. This file proves, over the functions of `AudienceState`
that the search runs, that the devices still agree on which sources count:

* `genuine_counts`: a source that a genuine write names counts on each device
  exactly when the state that judges it accepted that source, whether the write
  was made before or after the raise, and in the shared state or in its
  author's own;
* `sharedRead_le_branch`: what `Facts.sharedRead` says that a write had read is
  no later than the slot where its author's own state left the shared one,
  which `genuine_counts` asks for;
* `sharedRead_mono` and `forget_applyPart`: a device's later writes had read at
  least as much, so what its last landed write had read may be forgotten, and
  no verdict changes, before a raise lands too;
* `dated_applyPart`: a device that loads a raise's snapshot has the verdicts of
  its writer.
* `migrateRow_follows`: whatever a migration does to the row, its device's state
  still follows from the shared one, which `History` asks of each raise.
-/

namespace CovenQueue.SharedLog

/-! ## What counts -/

theorem counts_iff {s : AState} {rt : Nat} {x : WId} :
    s.counts rt x = true ↔ ∃ k ∈ s.kept, k.w = x ∧ k.accepted = true ∧ k.stop.unread rt = true := by
  simp [AState.counts, List.any_eq_true, and_assoc]

theorem unread_mono {e : Stop} {r t : Nat} (le : r ≤ t) (h : e.unread t = true) : e.unread r = true := by
  cases e <;> simp_all [Stop.unread]; omega

/-- A write that had read less counts at least the same sources. -/
theorem counts_mono {s : AState} {r t : Nat} {x : WId} (le : r ≤ t) (h : s.counts t x = true) :
    s.counts r x = true := by
  obtain ⟨k, mem, w, ok, stop⟩ := counts_iff.mp h
  exact counts_iff.mpr ⟨k, mem, w, ok, unread_mono le stop⟩

/-- Every change that counts was accepted. -/
def Sound (s : AState) : Prop := ∀ rt x, s.counts rt x = true → x ∈ s.accepted

/-- Every change that holds something of the row has a current record. -/
def Holding (s : AState) : Prop :=
  ∀ x ∈ s.holders, ∃ k ∈ s.kept, k.w = x ∧ k.accepted = true ∧ k.stop = .current

/-- `w` has no record yet, or, as a migration write that shows in its device's
rows before it lands, one that is current. -/
def Unended (s : AState) (w : WId) : Prop := ∀ k ∈ s.kept, k.w = w → k.accepted = true ∧ k.stop = .current

/-! ## The parts of a step -/

theorem record_kept (s : AState) (w : WId) (ok : Bool) :
    (s.record w ok).kept = if s.kept.any (·.w == w) then s.kept else s.kept ++ [⟨w, ok, .current⟩] := rfl

theorem record_accepted (s : AState) (w : WId) (ok : Bool) :
    (s.record w ok).accepted = if ok then w :: s.accepted else s.accepted := rfl

theorem record_holders (s : AState) (w : WId) (ok : Bool) : (s.record w ok).holders = s.holders := rfl

theorem close_holders (s : AState) (e : Stop) (u : List WId) : (s.close e u).holders = s.holders := rfl
theorem close_accepted (s : AState) (e : Stop) (u : List WId) : (s.close e u).accepted = s.accepted := rfl

/-- What a record becomes when the changes that hold nothing stop. -/
def closing (s : AState) (e : Stop) (u : List WId) (k : Kept) : Kept :=
  if k.stop == .current && !s.holders.contains k.w && !u.contains k.w then { k with stop := e } else k

theorem close_kept (s : AState) (e : Stop) (u : List WId) :
    (s.close e u).kept = s.kept.map (closing s e u) := rfl

theorem closing_same (s : AState) (e : Stop) (u : List WId) (k : Kept) :
    (closing s e u k).w = k.w ∧ (closing s e u k).accepted = k.accepted := by
  unfold closing; split <;> simp

theorem closing_unread {s : AState} {e : Stop} {u : List WId} {k : Kept} {r : Nat}
    (late : e.unread r = true) (h : k.stop.unread r = true) : (closing s e u k).stop.unread r = true := by
  unfold closing; split <;> simp_all

theorem mem_holders {s : AState} {x : WId} : x ∈ s.holders ↔
    (∃ t, s.supply = some (x, t)) ∨ (∃ c, s.title = some c ∧ c.setter = x) ∨
      (∃ c, s.color = some c ∧ c.setter = x) ∨ ∃ c, s.note = some c ∧ c.setter = x := by
  simp [AState.holders]

theorem cellOf_setter {sets : List (Col × Val)} {w : WId} {ts : Nat} {c : Col} {y : Cell}
    (h : cellOf sets w ts c = some y) : y.setter = w := by
  unfold cellOf at h
  cases f : sets.find? (·.1 == c) <;> simp [f] at h
  rw [← h]

theorem newer_from {o n : Option Cell} {y : Cell} (h : newer o n = some y) : o = some y ∨ n = some y := by
  cases o <;> cases n <;> simp_all [newer]
  split at h <;> simp_all

/-- Merging `w` gives the row no holder but `w`. -/
theorem merge_holders {s : AState} {w : WId} {ts : Nat} {k : Kind} {g : Nat} {sets : List (Col × Val)}
    {x : WId} (h : x ∈ (s.merge w ts k g sets).holders) : x ∈ s.holders ∨ x = w := by
  have cell : ∀ {o : Option Cell} {c : Col}, (∃ y, newer o (cellOf sets w ts c) = some y ∧ y.setter = x) →
      (∃ y, o = some y ∧ y.setter = x) ∨ x = w := by
    rintro o c ⟨y, eq, set⟩
    rcases newer_from eq with old | new
    · exact .inl ⟨y, old, set⟩
    · exact .inr (set.symm.trans (cellOf_setter new))
  have fresh : ∀ {c : Col}, (∃ y, (if k == .insert then cellOf sets w ts c else none) = some y ∧ y.setter = x) →
      x = w := by
    rintro c ⟨y, eq, set⟩
    split at eq
    · exact set.symm.trans (cellOf_setter eq)
    · cases eq
  have supply : (∃ t, (match s.supply with
      | some (z, t) => if k != .update && s.gen == g + 1 && decide (ts < t) then some (w, ts) else some (z, t)
      | none => none) = some (x, t)) → (∃ t, s.supply = some (x, t)) ∨ x = w := by
    rintro ⟨t, eq⟩
    cases f : s.supply with
    | none => simp [f] at eq
    | some z =>
      simp only [f] at eq
      split at eq
      · exact .inr (by simp_all)
      · exact .inl ⟨t, eq ▸ rfl⟩
  rw [mem_holders] at h ⊢
  unfold AState.merge at h
  dsimp only at h
  split at h
  · rcases h with ⟨t, eq⟩ | h | h | h
    · exact .inr (by simp_all)
    all_goals exact .inr (fresh h)
  · split at h
    · rcases h with h | h
      · exact (supply h).imp .inl id
      · exact .inl (.inr h)
    · rcases h with h | h | h | h
      · exact (supply h).imp .inl id
      · exact (cell h).imp (.inr ∘ .inl) id
      · exact (cell h).imp (.inr ∘ .inr ∘ .inl) id
      · exact (cell h).imp (.inr ∘ .inr ∘ .inr) id

theorem merge_kept (s : AState) (w : WId) (ts : Nat) (k : Kind) (g : Nat) (sets : List (Col × Val)) :
    (s.merge w ts k g sets).kept = s.kept ∧ (s.merge w ts k g sets).accepted = s.accepted := by
  unfold AState.merge; dsimp only; repeat' split
  all_goals exact ⟨rfl, rfl⟩

/-! ## Steps

Each change of an audience's state is one of these. They share a form: some
rows, then `w`'s record, then the stops. -/

/-- `t` is `s` with other cells, `w`'s change recorded as `ok` says, and the
changes that hold nothing stopped at `e`. -/
structure Changed (s t : AState) (w : WId) (ok : Bool) (e : Stop) (u : List WId) : Prop where
  kept : t.kept = ((if s.kept.any (·.w == w) then s.kept else s.kept ++ [⟨w, ok, .current⟩]).map (closing t e u))
  accepted : t.accepted = if ok then w :: s.accepted else s.accepted
  holders : ∀ x ∈ t.holders, x ∈ s.holders ∨ (x = w ∧ ok = true)

theorem changed_of {s m : AState} {w : WId} {ok : Bool} (e : Stop) (u : List WId)
    (kept : m.kept = s.kept) (accepted : m.accepted = s.accepted)
    (holders : ∀ x ∈ m.holders, x ∈ s.holders ∨ (x = w ∧ ok = true)) :
    Changed s ((m.record w ok).close e u) w ok e u where
  kept := by
    rw [close_kept, record_kept, kept]
    exact List.map_congr_left fun k _ => rfl
  accepted := by rw [close_accepted, record_accepted, accepted]
  holders := by rw [close_holders, record_holders]; exact holders

/-- **A merged part is such a change**, whatever its reading and its verdict. -/
theorem applyPart_changed (s : AState) (w : Write) (p : Part) (read : Reading) (rt : Nat) (e : Stop)
    (u : List WId) : ∃ ok, Changed s (s.applyPart w p read rt e u) w.id ok e u := by
  have refused : Changed s ((s.record w.id false).close e u) w.id false e u :=
    changed_of e u rfl rfl fun x h => .inl h
  have merged : ∀ sets, Changed s (((s.merge w.id w.ts p.kind p.gen sets).record w.id true).close e u)
      w.id true e u := fun sets =>
    changed_of e u (merge_kept ..).1 (merge_kept ..).2 fun x h => (merge_holders h).imp id (⟨·, rfl⟩)
  unfold AState.applyPart
  cases read <;> dsimp only
  · split
    · exact ⟨true, merged _⟩
    · exact ⟨false, refused⟩
  · split
    · exact ⟨true, merged _⟩
    · exact ⟨false, refused⟩
  · exact ⟨false, refused⟩

/-- One state follows from another by these steps, each of whose stops is above
what a write that read through `r` had read, or has no slot yet. A write that
they bring isn't one that the first state had accepted. -/
inductive Follows (r : Nat) : AState → AState → Prop
  | refl (s) : Follows r s s
  | change {s t v w ok e u} : Follows r s t → Changed t v w ok e u → e.unread r = true →
      Unended t w → w ∉ s.accepted → Follows r s v
  /-- A migration of a row with no title, or that doesn't rewrite titles. -/
  | columns {s t} (shape : Nat) (u : List WId) : Follows r s t →
      Follows r s ({ t with shape, color := none }.close .pending u)
  /-- What a migration read and did is noted. -/
  | noted {s t v} : Follows r s t → v.kept = t.kept → v.accepted = t.accepted → v.holders = t.holders →
      Follows r s v
  | dated {s t} (slot : Nat) : Follows r s t → r < slot → Follows r s (t.dated slot)
  | forget {s t} (through : Nat) : Follows r s t → through ≤ r → Follows r s (t.forget through)

theorem dated_counts_mono {s : AState} {r slot : Nat} (lt : r < slot) (x : WId) :
    (s.dated slot).counts r x = s.counts r x := by
  simp only [AState.dated, AState.counts, List.any_map]
  congr 1; funext k
  simp only [Function.comp]
  split
  · rename_i h; simp_all [Stop.unread]
  · rfl

/-- **Forgetting changes no verdict** on a write that had read past `through`. -/
theorem forget_counts {s : AState} {through rt : Nat} (le : through ≤ rt) (x : WId) :
    (s.forget through).counts rt x = s.counts rt x := by
  rw [Bool.eq_iff_iff, counts_iff, counts_iff]
  constructor
  · rintro ⟨k, mem, rest⟩; exact ⟨k, (List.mem_filter.mp mem).1, rest⟩
  · rintro ⟨k, mem, w, ok, stop⟩
    exact ⟨k, List.mem_filter.mpr ⟨mem, unread_mono le stop⟩, w, ok, stop⟩

theorem changed_counts {s t : AState} {w : WId} {ok : Bool} {e : Stop} {u : List WId} (c : Changed s t w ok e u)
    {r : Nat} (late : e.unread r = true) (un : Unended s w) :
    (∀ x, s.counts r x = true → t.counts r x = true) ∧
      ∀ x ∈ t.accepted, x ∈ s.accepted ∨ t.counts r x = true := by
  have carry : ∀ k ∈ (if s.kept.any (·.w == w) then s.kept else s.kept ++ [⟨w, ok, .current⟩]),
      k.accepted = true → k.stop.unread r = true → t.counts r k.w = true := by
    intro k mem yes unread
    refine counts_iff.mpr ⟨closing t e u k, ?_, (closing_same ..).1, (closing_same ..).2.trans yes,
      closing_unread late unread⟩
    rw [c.kept]; exact List.mem_map_of_mem mem
  constructor
  · intro x h
    obtain ⟨k, mem, rfl, yes, unread⟩ := counts_iff.mp h
    exact carry k (by split <;> simp [mem]) yes unread
  · intro x h
    rw [c.accepted] at h
    split at h
    · rename_i yes
      rcases List.mem_cons.mp h with rfl | old
      · right
        by_cases known : s.kept.any (·.w == x) = true
        · obtain ⟨k, mem, same⟩ := List.any_eq_true.mp known
          have same : k.w = x := by simpa using same
          obtain ⟨acc, stop⟩ := un k mem same
          have := carry k (by rw [ite_eq_left known]; exact mem) acc (by rw [stop]; rfl)
          rwa [same] at this
        · exact carry ⟨x, ok, .current⟩ (by rw [ite_eq_right known]; simp) yes rfl
      · exact .inl old
    · exact .inl h

/-- What a step keeps: each source that counted still does, each change it
accepts counts, and a new holder is a change that the first state hadn't
accepted. -/
theorem Follows.keeps {r : Nat} {s t : AState} (h : Follows r s t) :
    (∀ x, s.counts r x = true → t.counts r x = true) ∧
      (∀ x ∈ t.accepted, x ∈ s.accepted ∨ t.counts r x = true) ∧
      (∀ x ∈ t.holders, x ∈ s.holders ∨ x ∉ s.accepted) ∧ ∀ x ∈ s.accepted, x ∈ t.accepted := by
  induction h with
  | refl => exact ⟨fun _ h => h, fun _ h => .inl h, fun _ h => .inl h, fun _ h => h⟩
  | change _ c late un new ih =>
    obtain ⟨a, b, holds, d⟩ := ih
    obtain ⟨a', b'⟩ := changed_counts c late un
    refine ⟨fun x h => a' x (a x h), fun x h => ?_, fun x h => ?_, fun x h => ?_⟩
    · rcases b' x h with old | now
      · exact (b x old).imp id (a' x)
      · exact .inr now
    · rcases c.holders x h with old | ⟨rfl, _⟩
      · exact holds x old
      · exact .inr new
    · rw [c.accepted]; split <;> simp [d x h]
  | @columns t shape u _ ih =>
    obtain ⟨a, b, holds, d⟩ := ih
    have up : ∀ x, t.counts r x = true → ({ t with shape, color := none }.close .pending u).counts r x = true := by
      intro x h
      obtain ⟨k, mem, w, yes, unread⟩ := counts_iff.mp h
      exact counts_iff.mpr ⟨_, by rw [close_kept]; exact List.mem_map_of_mem mem, (closing_same ..).1.trans w,
        (closing_same ..).2.trans yes, closing_unread rfl unread⟩
    refine ⟨fun x h => up x (a x h), fun x h => (b x h).imp id (up x), fun x h => holds x ?_, d⟩
    rw [close_holders, mem_holders] at h
    rw [mem_holders]
    rcases h with h | h | ⟨_, h, _⟩ | h
    · exact .inl h
    · exact .inr (.inl h)
    · cases h
    · exact .inr (.inr (.inr h))
  | noted _ kept accepted holders ih =>
    simp only [AState.counts, kept, accepted, holders] at ih ⊢; exact ih
  | dated slot _ lt ih =>
    simp only [dated_counts_mono lt]; exact ih
  | forget through _ below ih =>
    simp only [forget_counts below]; exact ih

/-! ## What a state is -/

theorem changed_sound {s t : AState} {w : WId} {ok : Bool} {e : Stop} {u : List WId} (c : Changed s t w ok e u)
    (sound : ∀ k ∈ s.kept, k.accepted = true → k.w ∈ s.accepted) :
    ∀ k ∈ t.kept, k.accepted = true → k.w ∈ t.accepted := by
  intro k mem yes
  rw [c.kept] at mem
  obtain ⟨j, inside, rfl⟩ := List.mem_map.mp mem
  rw [(closing_same ..).2] at yes
  rw [(closing_same ..).1, c.accepted]
  have old : j ∈ s.kept → j.w ∈ if ok then w :: s.accepted else s.accepted := by
    intro h; split <;> simp [sound j h yes]
  split at inside
  · exact old inside
  · rcases List.mem_append.mp inside with h | h
    · exact old h
    · simp only [List.mem_singleton] at h; subst h
      simp only at yes; simp [yes]

/-- **A well-made state**: its accepted records are of accepted changes, and
what holds something of the row has a current record. -/
structure Well (s : AState) : Prop where
  sound : ∀ k ∈ s.kept, k.accepted = true → k.w ∈ s.accepted
  holding : Holding s

theorem Follows.well {r : Nat} {s t : AState} (h : Follows r s t) (well : Well s) : Well t := by
  induction h with
  | refl => exact well
  | @change t v w ok e u _ c _ un _ ih =>
    refine ⟨changed_sound c ih.sound, fun x h => ?_⟩
    have here : ∀ k ∈ (if t.kept.any (·.w == w) then t.kept else t.kept ++ [⟨w, ok, .current⟩]),
        k.w = x → k.accepted = true → k.stop = .current →
          ∃ k ∈ v.kept, k.w = x ∧ k.accepted = true ∧ k.stop = .current := by
      intro k mem same yes stop
      refine ⟨k, ?_, same, yes, stop⟩
      rw [c.kept]
      refine List.mem_map.mpr ⟨k, mem, ?_⟩
      unfold closing; rw [ite_eq_right]; simp [same, h]
    rcases c.holders x h with old | ⟨rfl, yes⟩
    · obtain ⟨k, mem, same, acc, stop⟩ := ih.holding x old
      exact here k (by split <;> simp [mem]) same acc stop
    · by_cases known : t.kept.any (·.w == x) = true
      · obtain ⟨k, mem, same⟩ := List.any_eq_true.mp known
        have same : k.w = x := by simpa using same
        exact here k (by rw [ite_eq_left known]; exact mem) same (un k mem same).1 (un k mem same).2
      · exact here ⟨x, ok, .current⟩ (by rw [ite_eq_right known]; simp) rfl yes rfl
  | @columns t shape u _ ih =>
    constructor
    · intro k mem yes
      rw [close_kept] at mem
      obtain ⟨j, inside, rfl⟩ := List.mem_map.mp mem
      rw [(closing_same ..).2] at yes
      rw [(closing_same ..).1]; exact ih.sound j inside yes
    · intro x h
      have old : x ∈ t.holders := by
        rw [close_holders, mem_holders] at h
        rw [mem_holders]
        rcases h with h | h | ⟨_, h, _⟩ | h
        · exact .inl h
        · exact .inr (.inl h)
        · cases h
        · exact .inr (.inr (.inr h))
      obtain ⟨k, mem, same, acc, stop⟩ := ih.holding x old
      refine ⟨k, ?_, same, acc, stop⟩
      rw [close_kept]
      refine List.mem_map.mpr ⟨k, mem, ?_⟩
      unfold closing; rw [ite_eq_right]
      rw [close_holders] at h
      simp [same, h]
  | noted _ kept accepted holders ih =>
    exact ⟨by rw [kept, accepted]; exact ih.sound, by unfold Holding; rw [kept, holders]; exact ih.holding⟩
  | @dated t slot _ _ ih =>
    constructor
    · intro k mem yes
      obtain ⟨j, inside, rfl⟩ := List.mem_map.mp mem
      have := ih.sound j inside
      split at yes <;> split <;> simp_all [AState.dated]
    · intro x h
      obtain ⟨k, mem, same, acc, stop⟩ := ih.holding x h
      exact ⟨k, List.mem_map.mpr ⟨k, mem, by simp [stop]⟩, same, acc, stop⟩
  | forget through _ _ ih =>
    constructor
    · intro k mem yes; exact ih.sound k (List.mem_filter.mp mem).1 yes
    · intro x h
      obtain ⟨k, mem, same, acc, stop⟩ := ih.holding x h
      exact ⟨k, List.mem_filter.mpr ⟨mem, by simp [stop, Stop.unread]⟩, same, acc, stop⟩

theorem Well.counts_accepted {s : AState} (well : Well s) {rt : Nat} {x : WId} (h : s.counts rt x = true) :
    x ∈ s.accepted := by
  obtain ⟨k, mem, rfl, yes, _⟩ := counts_iff.mp h
  exact well.sound k mem yes

theorem Well.holder_counts {s : AState} (well : Well s) {x : WId} (h : x ∈ s.holders) (rt : Nat) :
    s.counts rt x = true := by
  obtain ⟨k, mem, same, yes, stop⟩ := well.holding x h
  exact counts_iff.mpr ⟨k, mem, same, yes, by rw [stop]; rfl⟩

/-! ## The shared state and the states that leave it -/

/-- What a state that follows from `s` adds is new to `s`. -/
def Adds (s t : AState) : Prop :=
  (∀ x ∈ t.holders, x ∈ s.holders ∨ x ∉ s.accepted) ∧ ∀ x ∈ s.accepted, x ∈ t.accepted

theorem Follows.adds {r : Nat} {s t : AState} (h : Follows r s t) : Adds s t := h.keeps.2.2

theorem Adds.trans {s t v : AState} (a : Adds s t) (b : Adds t v) : Adds s v :=
  ⟨fun x h => (b.1 x h).elim (a.1 x) fun new => .inr fun old => new (a.2 x old), fun x h => b.2 x (a.2 x h)⟩

theorem Follows.trans {r : Nat} {s t v : AState} (a : Follows r s t) (b : Follows r t v) : Follows r s v := by
  induction b with
  | refl => exact a
  | change _ c late un new ih => exact .change ih c late un fun old => new (a.keeps.2.2.2 _ old)
  | columns shape u _ ih => exact .columns shape u ih
  | noted _ kept accepted holders ih => exact .noted ih kept accepted holders
  | dated slot _ lt ih => exact .dated slot ih lt
  | forget through _ below ih => exact .forget through ih below

theorem applyPart_follows {r : Nat} {s t : AState} (h : Follows r s t) (w : Write) (p : Part) (read : Reading)
    (rt : Nat) {e : Stop} (u : List WId) (late : e.unread r = true) (un : Unended t w.id)
    (new : w.id ∉ s.accepted) : Follows r s (t.applyPart w p read rt e u) :=
  let ⟨_, c⟩ := applyPart_changed t w p read rt e u
  .change h c late un new

/-- A migration's stops are pending, so they are above whatever a write had read. -/
theorem convertRow_follows {r : Nat} {s t : AState} (h : Follows r s t) (shape : Nat) (form : Option Nat)
    (w : WId) (ts : Nat) (u : List WId) (un : Unended t w) (new : w ∉ s.accepted) :
    Follows r s (t.convertRow shape form w ts u) := by
  unfold AState.convertRow
  split
  · refine .change (ok := true) (e := .pending) (u := u) h (changed_of _ _ rfl rfl ?_) rfl un new
    intro x h
    rw [mem_holders] at h ⊢
    rcases h with h | ⟨c, eq, set⟩ | ⟨_, h, _⟩ | h
    · exact .inl (.inl h)
    · cases eq; exact .inr ⟨set.symm, rfl⟩
    · cases h
    · exact .inl (.inr (.inr (.inr h)))
  · exact .columns shape u h

theorem close_unended {s : AState} {w : WId} {u : List WId} (e : Stop) (mine : w ∈ u) (un : Unended s w) :
    Unended (s.close e u) w := by
  intro k mem same
  rw [close_kept] at mem
  obtain ⟨j, inside, rfl⟩ := List.mem_map.mp mem
  have name : j.w = w := (closing_same ..).1.symm.trans same
  have stays : closing s e u j = j := by unfold closing; rw [ite_eq_right]; simp [name, mine]
  rw [stays]; exact un j inside name

theorem record_unended {s : AState} {w : WId} (un : Unended s w) : Unended (s.record w true) w := by
  intro k mem same
  rw [record_kept] at mem
  split at mem
  · exact un k mem same
  · rcases List.mem_append.mp mem with old | here
    · exact un k old same
    · simp only [List.mem_singleton] at here; subst here; exact ⟨rfl, rfl⟩

theorem convertRow_unended {s : AState} {w : WId} {u : List WId} (shape : Nat) (form : Option Nat) (ts : Nat)
    (mine : w ∈ u) (un : Unended s w) : Unended (s.convertRow shape form w ts u) w := by
  unfold AState.convertRow
  split
  · exact close_unended _ mine (record_unended (s := { s with shape, color := none, title := _ }) un)
  · exact close_unended _ mine (s := { s with shape, color := none }) un

/-- **Whatever a migration does to the row**, a rewrite, a delete, a new row or a
value from another row, is such a step. `u` has the migration write, which has no
slot yet. -/
theorem migrateRow_follows {r : Nat} {s t : AState} (h : Follows r s t) (a shape : Nat) (e : Effect)
    (store : Option AState) (first w : WId) (ts : Nat) {u : List WId} (mine : w ∈ u) (un : Unended t w)
    (new : w ∉ s.accepted) : Follows r s (t.migrateRow a shape e store first w ts u) := by
  have whole : ∀ m v : AState, Follows r s m → Unended m w → v.kept = m.kept → v.accepted = m.accepted →
      (∀ x ∈ v.holders, x ∈ m.holders ∨ x = w) → Follows r s ((v.record w true).close .pending u) :=
    fun m v follows un kept accepted holders =>
      .change follows (changed_of _ _ kept accepted fun x h => (holders x h).imp id (⟨·, rfl⟩)) rfl un new
  unfold AState.migrateRow
  extract_lets from_ t'
  have h' : Follows r s t' := .noted h rfl rfl rfl
  have un' : Unended t' w := un
  split
  · rename_i deletes gone titled c d label present
    split
    · refine whole t' _ h' un' rfl rfl fun x h => ?_
      have here : x ∈ [w] := h
      exact .inr (by simpa using here)
    · have hc : Follows r s c := convertRow_follows h' shape e.form w ts u un' new
      have hd : Follows r s d ∧ Unended d w := by
        have uc : Unended c w := convertRow_unended shape e.form ts mine un'
        show Follows r s (if titled = true then _ else _) ∧ Unended (if titled = true then _ else _) w
        split
        · exact ⟨.noted hc rfl rfl rfl, uc⟩
        · exact ⟨hc, uc⟩
      cases label with
      | some v =>
        refine whole d _ hd.1 hd.2 rfl rfl fun x h => ?_
        rw [mem_holders] at h ⊢
        rcases h with h | h | h | ⟨y, eq, set⟩
        · exact .inl (.inl h)
        · exact .inl (.inr (.inl h))
        · exact .inl (.inr (.inr (.inl h)))
        · cases eq; exact .inr set.symm
      | none => exact hd.1
  · split
    · refine whole t' _ h' un' rfl rfl fun x h => ?_
      have here : x ∈ [w, w] := h
      exact .inr (by simpa using here)
    · exact convertRow_follows h' shape none w ts u un' new

/-- **One audience's shared state at each slot.** `left k` is none at a slot
that every device reads on through, and at a raise it is the slot where the
raiser's own state left the shared one: the slot that its migration write had
read. Each load of a shared state ends the own one, so no raise is between
them (`newest`). -/
structure History (shared : Nat → AState) (left : Nat → Option Nat) : Prop where
  well : Well (shared 0)
  reads : ∀ k r, left (k + 1) = none → r ≤ k → Follows r (shared k) (shared (k + 1))
  raised : ∀ k m r, left (k + 1) = some m → r ≤ k → Follows r (shared m) (shared (k + 1))
  newest : ∀ k m, left (k + 1) = some m → m ≤ k ∧ ∀ j, m < j → j ≤ k → left j = none

variable {shared : Nat → AState} {left : Nat → Option Nat}

theorem History.wells (H : History shared left) (k : Nat) : Well (shared k) := by
  induction k using Nat.strongRecOn with
  | _ k ih =>
    cases k with
    | zero => exact H.well
    | succ k =>
      cases l : left (k + 1) with
      | none => exact (H.reads k 0 l (Nat.zero_le _)).well (ih k (Nat.lt_succ_self k))
      | some m => exact (H.raised k m 0 l (Nat.zero_le _)).well (ih m (Nat.lt_succ_of_le (H.newest k m l).1))

/-- With no raise between them, a later state adds to an earlier one. -/
theorem History.adds (H : History shared left) {q b : Nat} (le : q ≤ b)
    (none : ∀ j, q < j → j ≤ b → left j = none) : Adds (shared q) (shared b) := by
  induction b with
  | zero => cases Nat.le_zero.mp le; exact (Follows.refl (r := 0) _).adds
  | succ b ih =>
    by_cases same : q = b + 1
    · subst same; exact (Follows.refl (r := 0) _).adds
    · have le : q ≤ b := by omega
      exact (ih le fun j lt ge => none j lt (by omega)).trans
        (H.reads b 0 (none (b + 1) (by omega) (Nat.le_refl _)) (Nat.zero_le _)).adds

/-- **What two readers have in common.** The shared state at slot `k` follows
from the one at some slot `q` that a write through `b` had read, by steps whose
stops are above `b`; and no raise is between `q` and `b`. -/
theorem History.common (H : History shared left) {b : Nat} (k : Nat) (le : b ≤ k) :
    ∃ q, q ≤ b ∧ (∀ j, q < j → j ≤ b → left j = none) ∧ Follows b (shared q) (shared k) := by
  induction k using Nat.strongRecOn with
  | _ k ih =>
    by_cases same : b = k
    · subst same; exact ⟨b, Nat.le_refl _, fun j a c => by omega, .refl _⟩
    · obtain ⟨k, rfl⟩ : ∃ n, k = n + 1 := ⟨k - 1, by omega⟩
      have below : b ≤ k := by omega
      cases l : left (k + 1) with
      | none =>
        obtain ⟨q, a, c, f⟩ := ih k (Nat.lt_succ_self k) below
        exact ⟨q, a, c, f.trans (H.reads k b l below)⟩
      | some m =>
        obtain ⟨ge, none⟩ := H.newest k m l
        by_cases before : b ≤ m
        · obtain ⟨q, a, c, f⟩ := ih m (by omega) before
          exact ⟨q, a, c, f.trans (H.raised k m b l below)⟩
        · exact ⟨m, by omega, fun j a c => none j a (by omega), H.raised k m b l below⟩

/-- What `judge` says of a source that an author's rows `view` show, when both
follow from the one state `q`. -/
theorem names_count {r far : Nat} {q view judge : AState} (well : Well q) (seen : Adds q view)
    (since : Follows far q judge) (le : r ≤ far) {x : WId} (named : x ∈ view.holders) :
    judge.counts r x = true ↔ x ∈ judge.accepted := by
  refine ⟨(since.well well).counts_accepted, fun h => ?_⟩
  obtain ⟨up, new, _, _⟩ := since.keeps
  rcases seen.1 x named with held | unknown
  · exact counts_mono le (up x (well.holder_counts held far))
  · exact counts_mono le ((new x h).resolve_left unknown)

/-- **A genuine source counts exactly when it was accepted**, on each device.

The write's author shows `view`: the shared state at slot `b`, changed since by
its unsent writes and, when it had migrated, by its migration and the slots it
read in its own state. `b` is then where that state left the shared one, and
otherwise what the write had read. `r` is what the rule says that it had read
(`sharedRead_le_branch`).

The device that judges it has a state that follows from the shared one at `c`,
by steps whose stops are above `b`: the shared state at `c` itself, or an own
state that left it there, in which each stop is pending. No raise is between
`c` and `b`, since it would have ended that own state. -/
theorem genuine_counts (H : History shared left) {b r c : Nat} {view judge : AState} {x : WId}
    (seen : Adds (shared b) view) (named : x ∈ view.holders) (le : r ≤ b)
    (own : Follows b (shared c) judge) (none : ∀ j, c < j → j ≤ b → left j = none) :
    judge.counts r x = true ↔ x ∈ judge.accepted := by
  by_cases before : b ≤ c
  · obtain ⟨q, a, plain, f⟩ := H.common c before
    exact names_count (H.wells q) ((H.adds a plain).trans seen) (f.trans own) le named
  · exact names_count (H.wells c) ((H.adds (by omega) none).trans seen) own le named

/-! ## Forgetting, and loading a raise's snapshot -/

theorem applyPart_kept (s : AState) (f : List Kept → List Kept) (w : Write) (p : Part) (read : Reading) (rt : Nat)
    {e e' : Stop} (u : List WId) (known : (f s.kept).any (·.w == w.id) = s.kept.any (·.w == w.id))
    (counts : ∀ x, ({ s with kept := f s.kept } : AState).counts rt x = s.counts rt x)
    (add : ∀ ok, f (s.kept ++ [⟨w.id, ok, .current⟩]) = f s.kept ++ [⟨w.id, ok, .current⟩])
    (close : ∀ (t : AState) l, l = s.kept ∨ (∃ ok, l = s.kept ++ [⟨w.id, ok, .current⟩]) →
      (f l).map (closing t e' u) = f (l.map (closing t e u))) :
    ({ s with kept := f s.kept } : AState).applyPart w p read rt e' u =
      { s.applyPart w p read rt e u with kept := f (s.applyPart w p read rt e u).kept } := by
  have recorded : ∀ (m : AState) (ok : Bool), m.kept = s.kept →
      (({ m with kept := f s.kept } : AState).record w.id ok).close e' u =
        { (m.record w.id ok).close e u with kept := f ((m.record w.id ok).close e u).kept } := by
    intro m ok same
    have kept : (({ m with kept := f s.kept } : AState).record w.id ok |>.close e' u).kept =
        f ((m.record w.id ok).close e u).kept := by
      rw [close_kept, close_kept, record_kept, record_kept, same]
      show (if (f s.kept).any (·.w == w.id) then f s.kept else f s.kept ++ [⟨w.id, ok, .current⟩]).map
        (closing (m.record w.id ok) e' u) = _
      rw [known]
      split
      · exact close _ _ (.inl rfl)
      · rw [← add]; exact close _ _ (.inr ⟨_, rfl⟩)
    rw [← kept]; rfl
  have merge : ∀ sets, ({ s with kept := f s.kept } : AState).merge w.id w.ts p.kind p.gen sets =
      { s.merge w.id w.ts p.kind p.gen sets with kept := f s.kept } := by
    intro sets; unfold AState.merge; dsimp only; repeat' split
    all_goals first | rfl | contradiction
  have merged : ∀ sets, ((({ s with kept := f s.kept } : AState).merge w.id w.ts p.kind p.gen sets).record w.id
      true).close e' u = { ((s.merge w.id w.ts p.kind p.gen sets).record w.id true).close e u with
        kept := f (((s.merge w.id w.ts p.kind p.gen sets).record w.id true).close e u).kept } := by
    intro sets; rw [merge]; exact recorded _ true (merge_kept ..).1
  have all : p.srcs.all (({ s with kept := f s.kept } : AState).counts rt) = p.srcs.all (s.counts rt) :=
    congrArg _ (funext counts)
  unfold AState.applyPart
  rw [all]
  by_cases yes : p.srcs.all (s.counts rt) = true
  · simp only [yes, ite_true]
    cases read <;> dsimp only
    · exact merged _
    · exact merged _
    · exact recorded s false rfl
  · simp only [yes]
    cases read <;> exact recorded s false rfl

/-- **Forgetting changes nothing that comes after.** A device that forgot what
stopped at or below `through` applies each write that had read past it as one
that kept it all, and is left with the same state, less what it forgot. -/
theorem forget_applyPart {s : AState} {through : Nat} {w : Write} (p : Part) (read : Reading) {rt : Nat}
    {e : Stop} (u : List WId) (le : through ≤ rt) (late : e.unread through = true) (un : Unended s w.id) :
    (s.forget through).applyPart w p read rt e u = (s.applyPart w p read rt e u).forget through := by
  refine applyPart_kept s (·.filter fun k => k.stop.unread through) w p read rt u ?_ (forget_counts le) ?_ ?_
  · rw [Bool.eq_iff_iff, List.any_eq_true, List.any_eq_true]
    constructor
    · rintro ⟨k, mem, same⟩; exact ⟨k, (List.mem_filter.mp mem).1, same⟩
    · rintro ⟨k, mem, same⟩
      exact ⟨k, List.mem_filter.mpr ⟨mem, by rw [(un k mem (by simpa using same)).2]; rfl⟩, same⟩
  · intro ok; simp [List.filter_append, Stop.unread]
  · intro t l _
    rw [List.filter_map]
    congr 1
    refine List.filter_congr fun k _ => ?_
    simp only [Function.comp, closing]
    split
    · rename_i h; simp only [Bool.and_eq_true, beq_iff_eq] at h; rw [h.1.1, late]; rfl
    · rfl

/-- **A load gives the verdicts of the snapshot's writer.** The raiser applied
the slots below its raise with pending stops. A state that had each of them
dated at the raise from the start is the same, so it doesn't matter which of
them the snapshot covers and which a device reads after it. -/
theorem dated_applyPart {s : AState} {raise : Nat} {w : Write} (p : Part) (read : Reading) {rt : Nat}
    (u : List WId) (below : rt < raise) :
    (s.dated raise).applyPart w p read rt (.at raise) u = (s.applyPart w p read rt .pending u).dated raise := by
  let date : Kept → Kept := fun k => if k.stop == .pending then { k with stop := .at raise } else k
  refine applyPart_kept s (·.map date) w p read rt u ?_ (dated_counts_mono below) ?_ ?_
  · rw [List.any_map]; congr 1; funext k; simp only [Function.comp, date]; split <;> rfl
  · intro ok; simp [date]
  · intro t l _
    rw [List.map_map, List.map_map]
    refine List.map_congr_left fun k _ => ?_
    obtain ⟨x, acc, stop⟩ := k
    cases stop <;> simp only [Function.comp, date, closing] <;> repeat' split
    all_goals simp_all

/-! ## What a write had read of the shared state -/

theorem sharedRead_le (f : Facts) (w : Write) : f.sharedRead w ≤ w.rt := by
  unfold Facts.sharedRead; split
  · exact Nat.le_refl _
  · split <;> omega

/-- A device's migration writes are in number order, and its reads never go
back (§7.1). -/
def Facts.InOrder (f : Facts) : Prop :=
  f.markers.Pairwise fun m n => m.id.dev = n.id.dev → m.rt ≤ n.rt

theorem found_le {l : List Write} {p : Write → Bool} {d m n : _} (order : l.Pairwise fun m n => m.id.dev = n.id.dev → m.rt ≤ n.rt)
    (dev : ∀ w, p w = true → w.id.dev = d) (found : l.find? p = some m) (mem : n ∈ l) (ok : p n = true) : m.rt ≤ n.rt := by
  induction l with
  | nil => cases mem
  | cons a l ih =>
    rw [List.pairwise_cons] at order
    rw [List.find?_cons] at found
    split at found
    · rename_i yes
      cases found
      rcases List.mem_cons.mp mem with rfl | later
      · exact Nat.le_refl _
      · exact order.1 n later ((dev _ yes).trans (dev _ ok).symm)
    · rename_i no
      rcases List.mem_cons.mp mem with rfl | later
      · simp [ok] at no
      · exact ih order.2 found later

theorem sharedRead_first {f : Facts} (order : f.InOrder) {w m : Write}
    (own : ¬ f.breaking w.ver ≤ f.reached w.rt) (mem : m ∈ f.markers) (dev : m.id.dev = w.id.dev)
    (above : f.reached w.rt < f.breaking m.ver) : f.sharedRead w ≤ m.rt := by
  unfold Facts.sharedRead
  rw [ite_eq_right own]
  have ok : (m.id.dev == w.id.dev && decide (f.reached w.rt < f.breaking m.ver)) = true := by simp [dev, above]
  split
  · rename_i n found
    have := found_le (d := w.id.dev) order (fun x h => by simp at h; exact h.1) found mem ok
    omega
  · rename_i no; exact absurd ok (by simpa using List.find?_eq_none.mp no m mem)

/-- **The rule reads no further than the author's own state had.** `m` is the
migration write that made it, from the shared state at the slot that `m` had
read. No raise ended it before `w`, so the audience hadn't reached `m`'s
version where `w` read to. -/
theorem sharedRead_le_branch {f : Facts} (order : f.InOrder) {w m : Write} (mem : m ∈ f.markers)
    (dev : m.id.dev = w.id.dev) (above : f.reached w.rt < f.breaking m.ver)
    (made : f.breaking m.ver ≤ f.breaking w.ver) : f.sharedRead w ≤ m.rt :=
  sharedRead_first order (by omega) mem dev above

/-- **A device's later write had read at least as much**, so a device may
forget what its last landed write had read past. `v` is the later one: it read
no less, on an app that was no older, and a migration to a newer breaking
version than `w`'s came after `w`. -/
theorem sharedRead_mono {f : Facts} (order : f.InOrder) (grows : ∀ i j, i ≤ j → f.reached i ≤ f.reached j)
    {w v : Write} (dev : v.id.dev = w.id.dev) (read : w.rt ≤ v.rt) (app : f.breaking w.ver ≤ f.breaking v.ver)
    (after : ∀ m ∈ f.markers, m.id.dev = w.id.dev → f.breaking w.ver < f.breaking m.ver → w.rt ≤ m.rt) :
    f.sharedRead w ≤ f.sharedRead v := by
  have le := sharedRead_le f w
  have reach := grows _ _ read
  by_cases shared : f.breaking v.ver ≤ f.reached v.rt
  · have : f.sharedRead v = v.rt := by unfold Facts.sharedRead; rw [ite_eq_left shared]
    omega
  -- what made `v`'s state its author's own had read as much as `w`
  have made : ∀ n, f.markers.find? (fun m => m.id.dev == v.id.dev && decide (f.reached v.rt < f.breaking m.ver)) =
      some n → f.sharedRead w ≤ n.rt := by
    intro n found
    have ok := List.find?_some found
    have mem := List.mem_of_find?_eq_some found
    simp only [Bool.and_eq_true, beq_iff_eq, decide_eq_true_eq] at ok
    by_cases before : f.breaking w.ver ≤ f.reached w.rt
    · have := after n mem (ok.1.trans dev) (by omega); omega
    · exact sharedRead_first order before mem (ok.1.trans dev) (by omega)
  conv => rhs; unfold Facts.sharedRead
  rw [ite_eq_right shared]
  split
  · rename_i n found; have := made n found; omega
  · omega

end CovenQueue.SharedLog
