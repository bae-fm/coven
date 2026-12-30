import CovenSequence.Retention

/-!
# Finding a joining member's key through retention

The scan projects copies of one usable store key for the request's member:
those for the request's exact credential (`copy`), and those sealed to
another pair of that member (`other`). Signature, box opening and membership
are checked by the ordinary reader after finding that key. A joiner's copies
sit in the slot of the admission that admits it, so the slot a copy is found
in is that admission (coven.md §13.2). A floor captures the slots carrying
copies for its sealing key through `at`, which covers every selected
snapshot. Key rotation supplies its own copies before introducing the
replacement key; this projection fixes a key, which holds while history binds
the request's pair. A removal of the admitted member after the admission
stops the device it registered
(`Admission.removal_stops_admitted_device`); that is outside an admission
promise.

A device joining as another device of an existing member meets `other`: a
floor carries its key's copies from its writer's whole history, the member's
earlier admission among them, and a rotation while the request waits seals a
copy to the pair the member's other devices hold. The join can't tell an
older pair from a newer one, so it takes nothing from such a copy
(`other_pairs_change_nothing`, `other_pair_copy_is_no_replacement`).

A scan round reads the current floor prefix, then the next kept slot. Retention
may change between rounds without any grace. A missing slot after a stale floor
read requires another floor read, not a decline; `miss_requires_refresh` proves
this from the full storage model. Successful reads and continued polling are
needed for liveness, as for the ordinary sequence reader.
-/
namespace CovenSequence.JoinScan

/-- Original copies of the floor's sealing key, captured through its writer's
applied position. The predicate says which recipient credentials it takes. -/
def capture (copy : Nat → Bool) (capturedAt : Nat) : List Nat :=
  ((List.range capturedAt).map (· + 1)).filter copy

theorem captured_iff (copy : Nat → Bool) (capturedAt slot : Nat) :
    slot ∈ capture copy capturedAt ↔ 0 < slot ∧ slot ≤ capturedAt ∧ copy slot = true := by
  simp only [capture, List.mem_filter, List.mem_map, List.mem_range]
  constructor
  · rintro ⟨⟨i, hi, rfl⟩, hc⟩
    exact ⟨by omega, by omega, hc⟩
  · rintro ⟨hp, ha, hc⟩
    exact ⟨⟨slot - 1, by omega, by omega⟩, hc⟩

/-- Capture follows from the writer's applied position and snapshot coverage;
it is not an assumption that a deleted approval remains available. -/
theorem floor_captures_deleted_copy {S : Sig} (R : Rules S)
    {st : Store S} {seq : Nat → Slot S} (good : Good R st seq)
    (audience : S.Aud) (copy : Nat → Bool) (capturedAt slot : Nat)
    (applied : st.floor.covers audience ≤ capturedAt) (positive : 0 < slot)
    (deleted : slot < st.floor.start) (approval : copy slot = true) :
    slot ∈ capture copy capturedAt := by
  have := good.start_le audience
  exact (captured_iff copy capturedAt slot).mpr ⟨positive, by omega, approval⟩

/-- The floor writer has applied each selected announcement. Its coverage
precedes that announcement, so the capture includes every deleted slot. -/
theorem capture_covers_floor {S : Sig} (R : Rules S)
    {st : Store S} {seq : Nat → Slot S} (good : Good R st seq)
    (audience : S.Aud) (capturedAt : Nat)
    (announcements : ∀ a author w, 1 ≤ a → a ≤ st.head →
      seq a = .snapshot author audience (st.floor.covers audience) w (st.floor.path audience) →
      AppliedTo R seq audience a → a ≤ capturedAt) :
    st.floor.covers audience ≤ capturedAt := by
  rcases good.floor_announced audience with zero | ⟨a, author, w, positive, claimed, slot, applied⟩
  · omega
  · have bound := announcements a author w positive claimed slot applied
    have valid := applied.2
    rw [slot] at valid
    simp only [audValid, Bool.and_eq_true, decide_eq_true_eq] at valid
    omega

theorem kept_copy_readable {S : Sig} (R : Rules S)
    {st : Store S} {seq : Nat → Slot S} (good : Good R st seq)
    (slot : Nat) (positive : 0 < slot) (claimed : slot ≤ st.head)
    (kept : st.floor.start ≤ slot) : st.slot slot = some (seq slot) := by
  rw [good.kept_genuine slot kept, good.first_genuine slot positive claimed]

/-- Clear metadata used by the scan. The projection permits deletion of the
whole prefix immediately. -/
structure View where
  first : Nat
  head : Nat
  /-- The floor's copies for the request's pair. -/
  copies : List Nat
  /-- The floor's copies for the member's other pairs. -/
  others : List Nat

structure Scan where
  /-- The next slot to inspect, not the last applied slot. -/
  scanned : Nat
  key : Bool
  /-- The rounds so far met a copy for another pair of the member. -/
  past : Bool
  deriving DecidableEq

inductive Result where
  | advance (scan : Scan)
  | key
  /-- `past` as the scan's, at the end. -/
  | endOfSequence (past : Bool)
  deriving DecidableEq

/-- One round; an acquired key ends the keyless scan. -/
def read (copy other : Nat → Bool) (view : View) (scan : Scan) : Result :=
  if scan.key || !view.copies.isEmpty then .key
  else
    let past := scan.past || !view.others.isEmpty
    let next := max scan.scanned view.first
    if next ≤ view.head then
      if copy next then .key else .advance ⟨next + 1, false, past || other next⟩
    else .endOfSequence past

/-- A retained sequence and a floor captured through its applied position. -/
def view (copy other : Nat → Bool) (first head capturedAt : Nat) : View :=
  ⟨first, head, capture copy capturedAt, capture other capturedAt⟩

/-- Every round finds a key or strictly advances toward the claimed copy.
Neither clocks nor a grace interval occur in the premises. -/
theorem approved_progress (copy other : Nat → Bool) (first head capturedAt approval : Nat)
    (positive : 0 < approval) (claimed : approval ≤ head)
    (covered : first ≤ capturedAt + 1) (yes : copy approval = true)
    (scan : Scan) (unread : scan.scanned ≤ approval) :
    read copy other (view copy other first head capturedAt) scan = .key ∨
      ∃ next, read copy other (view copy other first head capturedAt) scan = .advance next ∧
        scan.scanned < next.scanned ∧ next.scanned ≤ approval := by
  by_cases captured : (capture copy capturedAt).isEmpty = false
  · exact Or.inl (by simp [read, view, captured])
  have empty : capture copy capturedAt = [] := by
    cases h : capture copy capturedAt with
    | nil => rfl
    | cons x xs => simp [h] at captured
  have kept : first ≤ approval := by
    by_cases h : first ≤ approval
    · exact h
    have hc := (captured_iff copy capturedAt approval).mpr ⟨positive, by omega, yes⟩
    simp [empty] at hc
  by_cases held : scan.key = true
  · exact Or.inl (by simp [read, held])
  have noKey : scan.key = false := by cases h : scan.key <;> simp_all
  have bound : max scan.scanned first ≤ approval := by omega
  by_cases hit : copy (max scan.scanned first) = true
  · exact Or.inl (by simp [read, view, empty, noKey, hit, show max scan.scanned first ≤ head by omega])
  · have before : max scan.scanned first < approval := by
      by_cases h : max scan.scanned first < approval
      · exact h
      have eq : max scan.scanned first = approval := by omega
      exact False.elim (hit (eq ▸ yes))
    refine Or.inr ⟨⟨max scan.scanned first + 1, false,
      scan.past || !(capture other capturedAt).isEmpty || other (max scan.scanned first)⟩,
      ?_, by simp; omega, by simp; omega⟩
    simp [read, view, empty, noKey, hit, show max scan.scanned first ≤ head by omega]

/-- Retention may choose a different floor and capture at every round. -/
def run (copy other : Nat → Bool) (views : Nat → View) (round : Nat) (scan : Scan) :
    Nat → Result
  | 0 => .advance scan
  | fuel + 1 => match read copy other (views round) scan with
    | .advance next => run copy other views (round + 1) next fuel
    | result => result

theorem key_terminal (copy other : Nat → Bool) (views : Nat → View) :
    ∀ fuel extra round scan, run copy other views round scan fuel = .key →
      run copy other views round scan (fuel + extra) = .key := by
  intro fuel
  induction fuel with
  | zero => intro extra round scan h; cases h
  | succ fuel ih =>
    intro extra round scan h
    rw [Nat.succ_add]
    simp only [run] at h ⊢
    cases hr : read copy other (views round) scan with
    | key => simp
    | endOfSequence past => simp [hr] at h
    | advance next =>
      simp only [hr] at h ⊢
      exact ih extra (round + 1) next h

/-- Any schedule of retention, including immediate deletion, yields the key
within the remaining distance to the approval plus one successful round. -/
theorem approved_eventually_key (copy other : Nat → Bool) (first head capturedAt : Nat → Nat)
    (approval : Nat) (positive : 0 < approval) (yes : copy approval = true)
    (claimed : ∀ round, approval ≤ head round)
    (covered : ∀ round, first round ≤ capturedAt round + 1)
    (round : Nat) (scan : Scan) (unread : scan.scanned ≤ approval) :
    run copy other (fun r => view copy other (first r) (head r) (capturedAt r)) round scan
      (approval + 1 - scan.scanned) = .key := by
  generalize hn : approval + 1 - scan.scanned = fuel
  induction fuel using Nat.strongRecOn generalizing round scan with
  | ind fuel ih =>
    obtain ⟨n, rfl⟩ := Nat.exists_eq_succ_of_ne_zero (by omega : fuel ≠ 0)
    simp only [run]
    rcases approved_progress copy other (first round) (head round) (capturedAt round) approval
      positive (claimed round) (covered round) yes scan unread with found | ⟨next, step, advances, bound⟩
    · rw [found]
    · rw [step]
      have target := ih (approval + 1 - next.scanned) (by omega) (round + 1) next bound rfl
      have enough : approval + 1 - next.scanned ≤ n := by omega
      have extra := key_terminal copy other
        (fun r => view copy other (first r) (head r) (capturedAt r))
        (approval + 1 - next.scanned) (n - (approval + 1 - next.scanned)) (round + 1) next target
      simpa [show approval + 1 - next.scanned + (n - (approval + 1 - next.scanned)) = n by omega]
        using extra

/-- A slot miss below a claimed approval cannot be an end observation. Reading
the current floor either obtains its copy or strictly advances the scan. -/
theorem miss_requires_refresh {S : Sig} (R : Rules S)
    {st : Store S} {seq : Nat → Slot S} (good : Good R st seq)
    {next approval : Nat} (positive : 0 < next) (unread : next ≤ approval)
    (claimed : approval ≤ st.head) (missing : st.slot next = none) :
    next < st.floor.start := by
  by_cases h : next < st.floor.start
  · exact h
  rw [good.kept_genuine next (by omega), good.first_genuine next positive (by omega)] at missing
  cases missing

/-- Even if retention runs again between the slot miss and the floor GET,
the fresh prefix supplies the copy or a strictly later scan position. -/
theorem raced_miss_recovers {S : Sig} (R : Rules S)
    {st st' : Store S} {seq : Nat → Slot S} (good : Good R st seq)
    (changes : StoreSteps R seq st st') (audience : S.Aud)
    (copy : Nat → Bool) (capturedAt next approval : Nat)
    (applied : st'.floor.covers audience ≤ capturedAt)
    (positive : 0 < next) (unread : next ≤ approval) (claimed : approval ≤ st.head)
    (yes : copy approval = true) (missing : st.slot next = none) :
    approval ∈ capture copy capturedAt ∨ next < st'.floor.start ∧ st'.floor.start ≤ approval := by
  have past := miss_requires_refresh R good positive unread claimed missing
  have mono : st.floor.start ≤ st'.floor.start := by
    have monotone : ∀ {a b : Store S}, StoreSteps R seq a b → a.floor.start ≤ b.floor.start := by
      intro a b steps
      induction steps with
      | refl => exact Nat.le_refl _
      | step step _ ih => exact Nat.le_trans (store_mono R step).1 ih
    exact monotone changes
  by_cases deleted : approval < st'.floor.start
  · exact Or.inl (floor_captures_deleted_copy R (stores_good R changes good)
      audience copy capturedAt approval applied (by omega) deleted yes)
  · exact Or.inr ⟨by omega, by omega⟩

/-- A scan with no matching copies reaches the real end, whatever copies for
other pairs it meets; a deleted prefix does not keep a genuinely declined
request waiting forever. -/
theorem no_copy_reaches_end (other : Nat → Bool) (first head : Nat) (others : Nat → List Nat) :
    ∀ fuel round scan, scan.key = false → 0 < fuel → head + 1 < scan.scanned + fuel →
      ∃ past, run (fun _ => false) other (fun r => ⟨first, head, [], others r⟩) round scan fuel =
        .endOfSequence past := by
  intro fuel
  induction fuel with
  | zero => intro round scan key positive enough; omega
  | succ fuel ih =>
    intro round scan key positive enough
    simp only [run, read, key, List.isEmpty_nil, Bool.not_true, Bool.or_self, Bool.false_eq_true,
      ↓reduceIte]
    by_cases kept : max scan.scanned first ≤ head
    · simp only [kept, ↓reduceIte]
      exact ih (round + 1) ⟨max scan.scanned first + 1, false, _⟩ rfl (by omega) (by simp; omega)
    · exact ⟨scan.past || !(others round).isEmpty, by simp [kept]⟩

/-! ## Copies for the member's other pairs -/

/-- A result without what the scan met of other pairs: all a join reads. -/
def Result.ofRequest : Result → Result
  | .advance scan => .advance { scan with past := false }
  | .key => .key
  | .endOfSequence _ => .endOfSequence false

/-- One round finds its key, or goes on, or reaches the end, as it would over
storage with no copy for another pair. -/
theorem read_ofRequest (copy other : Nat → Bool) (view : View) (scan : Scan) :
    (read copy other view scan).ofRequest =
      (read copy (fun _ => false) { view with others := [] } { scan with past := false }).ofRequest := by
  simp only [read]
  split
  · rfl
  split
  · split <;> rfl
  · rfl

/-- **Copies for other pairs change nothing a join reads.** Under any schedule
of retention, the scan finds its key, or reaches the end, exactly as over
storage without them. So `outcome` answers the same whether a rotation, a
floor or an earlier admission put one there. -/
theorem other_pairs_change_nothing (copy other : Nat → Bool) (views : Nat → View) :
    ∀ fuel round scan, (run copy other views round scan fuel).ofRequest =
      (run copy (fun _ => false) (fun r => { views r with others := [] }) round
        { scan with past := false } fuel).ofRequest := by
  intro fuel
  induction fuel with
  | zero => intro round scan; rfl
  | succ fuel ih =>
    intro round scan
    have step := read_ofRequest copy other (views round) scan
    simp only [run]
    cases own : read copy other (views round) scan with
    | key =>
      cases bare : read copy (fun _ => false) { views round with others := [] }
        { scan with past := false } <;> simp_all [Result.ofRequest]
    | endOfSequence past =>
      cases bare : read copy (fun _ => false) { views round with others := [] }
        { scan with past := false } <;> simp_all [Result.ofRequest]
    | advance next =>
      cases bare : read copy (fun _ => false) { views round with others := [] }
          { scan with past := false } with
      | key => simp [own, bare, Result.ofRequest] at step
      | endOfSequence past => simp [own, bare, Result.ofRequest] at step
      | advance alone =>
        simp only [own, bare, Result.ofRequest, Result.advance.injEq] at step
        have noPast : alone.past = false := by
          simp only [read, List.isEmpty_nil, Bool.not_true, Bool.or_false] at bare
          split at bare
          · cases bare
          split at bare
          · split at bare
            · cases bare
            · cases bare; rfl
          · cases bare
        have same : alone = { next with past := false } := by
          rw [step]
          cases alone
          simp_all
        simp only [same]
        exact ih (round + 1) next

/-- **Counterexample: a join that reads another pair's copy as its
replacement.** Carol's new phone asks after slot 3. A rotation at slot 5,
while the request waits, seals a copy to the pair her laptop holds: the check
reaches the end having met it. Read as a replacement, the join would fail,
though Ana's approval at slot 7 then supplies the phone's key. A floor
carrying her laptop's admission is the other source. The next check goes on
past slot 5 with what the first one met (`Scan.past`), and finds the phone's copy
once Ana approves. -/
theorem other_pair_copy_is_no_replacement :
    run (fun _ => false) (fun slot => slot == 5) (fun _ => ⟨1, 6, [], []⟩) 0
        ⟨4, false, false⟩ 4 = .endOfSequence true ∧
      run (fun _ => false) (fun slot => slot == 2) (fun _ => ⟨1, 6, [], [2]⟩) 0
        ⟨4, false, false⟩ 4 = .endOfSequence true ∧
      run (fun _ => false) (fun slot => slot == 5) (fun _ => ⟨1, 6, [], []⟩) 0
        ⟨7, false, true⟩ 4 = .endOfSequence true ∧
      run (fun slot => slot == 7) (fun slot => slot == 5) (fun _ => ⟨1, 7, [], []⟩) 0
        ⟨7, false, true⟩ 4 = .key := by
  decide

/-! ## A restore's or an unlock's answer

A restore or an unlock looks for the floor's sealing key, not for some store
key: a kept slot may carry a copy of an older one. With no floor, the slots
read by the forward pass supply the keys, so any store key ends the scan. A
scan that fails keeps what it learned with how far it got: the next one reads
on from there, so only the kept value tells it what the slots before showed.
Each scan reads the floor again, so the floor's copies are not kept.

A store key is a number. The copies of one that open for the call's pair are
in `opens`; a copy of it that names the member, with whichever pair, puts it in
`names`. Storage is unchanged between the rounds of a scan and between scans,
so a miss at the end is the end of the sequence. -/

/-- What the newest floor gives the scan. -/
structure Floor where
  /-- The first kept slot. -/
  first : Nat
  /-- The store key that seals the floor. -/
  key : Nat
  /-- The store keys its copies open for the call's pair. -/
  opens : List Nat
  /-- The store keys its copies name the member for. -/
  names : List Nat
  /-- One of its copies names the member with a pair the call doesn't have. -/
  past : Bool
  deriving DecidableEq

/-- What a kept slot gives the scan. -/
structure ReadSlot where
  /-- The store keys its copies open for the call's pair. -/
  opens : List Nat
  /-- The store keys its copies name the member for. -/
  names : List Nat
  /-- One of its copies names the member with a pair the call doesn't have. -/
  past : Bool
  /-- The key that seals the slot. -/
  sealedWith : Nat

/-- Storage as a scan reads it. -/
structure Shared where
  floor : Option Floor
  slot : Nat → ReadSlot
  /-- The last slot of the sequence. -/
  head : Nat

/-- What the installation that calls applied. -/
structure Installed where
  /-- The history it applied has the member. -/
  member : Bool
  /-- The last slot it applied. -/
  through : Nat

/-- What a scan that failed keeps: the next slot to read, what the slots before
it showed, and the sealing key of the newest floor read, or while no floor has
been read that of the first slot read. -/
structure Kept where
  next : Nat
  past : Bool
  /-- The store keys the slots' copies opened. -/
  opened : List Nat
  /-- The store keys the slots' copies name the member for. -/
  named : List Nat
  sealedWith : Option Nat
  deriving DecidableEq

/-- What a restore or an unlock that does not go on answers (coven.md §13.1). -/
inductive Answer where
  /-- The member was removed from the store. -/
  | removed
  | replaced
  /-- The sequence is there, and the call lacks the key `key`. -/
  | lacksKey (key : Nat)
  /-- The store has neither a floor nor a first slot. -/
  | noStore
  deriving DecidableEq

/-- The slot the store's kept slots start at. -/
def Shared.first (s : Shared) : Nat := (s.floor.map (·.first)).getD 1

/-- The keys the call's pair opens: the floor's, and those the slots showed. -/
def Shared.opened (s : Shared) (kept : Kept) : List Nat :=
  (s.floor.map (·.opens)).getD [] ++ kept.opened

/-- Whether the scan has what it looks for: the floor's key, or with no floor
some store key. -/
def Shared.found (s : Shared) (kept : Kept) : Bool :=
  match s.floor with
  | some floor => (s.opened kept).contains floor.key
  | none => !(s.opened kept).isEmpty

/-- The answer at the end of the sequence, read up to the slot `stop`, the next
one to read. -/
def answer (s : Shared) (installed : Installed) (stop : Nat) (kept : Kept) : Answer :=
  match s.floor with
  | some floor =>
    let named := (floor.names ++ kept.named).contains floor.key
    if !named && installed.member && decide (installed.through < stop) then .removed
    else if named || (s.opened kept).isEmpty && (floor.past || kept.past) then .replaced
    else .lacksKey floor.key
  | none =>
    if kept.past then .replaced
    else match kept.sealedWith with
      | some key => .lacksKey key
      | none => .noStore

/-- The kept value after reading the slot `at_`. -/
def Kept.reads (kept : Kept) (floorKey : Option Nat) (at_ : Nat) (read : ReadSlot) : Kept :=
  { next := at_ + 1
    past := kept.past || read.past
    opened := kept.opened ++ read.opens
    named := kept.named ++ read.names
    sealedWith := floorKey.or (kept.sealedWith.or (some read.sealedWith)) }

/-- One scan of unchanged storage from a kept value. A scan that has what it
looks for gives `none`: the call goes on, and keeps nothing. One that reaches
the end without it gives its answer and what it keeps. -/
def restore (s : Shared) (installed : Installed) (kept : Kept) : Option (Answer × Kept) :=
  if s.found kept then none
  else
    let at_ := max kept.next s.first
    if _h : at_ ≤ s.head then
      restore s installed (kept.reads (s.floor.map (·.key)) at_ (s.slot at_))
    else
      let last := { kept with next := at_, sealedWith := (s.floor.map (·.key)).or kept.sealedWith }
      some (answer s installed at_ last, last)
termination_by s.head + 1 - max kept.next s.first
decreasing_by
  simp only [Kept.reads]
  omega

/-- **A second scan from the kept value answers as the first did** while
storage is unchanged, and keeps the same value: with a floor whose key it
lacks too, after its slots showed an older key. -/
theorem second_scan_same_answer (s : Shared) (installed : Installed) (kept next : Kept)
    (given : Answer) (failed : restore s installed kept = some (given, next)) :
    restore s installed next = some (given, next) := by
  induction kept using restore.induct s with
  | case1 kept found =>
    rw [restore, if_pos found] at failed
    cases failed
  | case2 kept lacks at_ more ih =>
    rw [restore, if_neg lacks] at failed
    simp only [show max kept.next s.first = at_ from rfl, dif_pos more] at failed
    exact ih failed
  | case3 kept lacks at_ ended =>
    rw [restore, if_neg lacks] at failed
    simp only [show max kept.next s.first = at_ from rfl, dif_neg ended] at failed
    injection failed with failed
    injection failed with sameAnswer sameKept
    subst sameAnswer sameKept
    have stays : max at_ s.first = at_ := by simp only [at_]; omega
    have keeps : ∀ k : Option Nat, (s.floor.map (·.key)).or ((s.floor.map (·.key)).or k) =
        (s.floor.map (·.key)).or k := fun k => by cases s.floor <;> rfl
    have again : ¬s.found
        { kept with next := at_, sealedWith := (s.floor.map (·.key)).or kept.sealedWith } = true :=
      lacks
    rw [restore, if_neg again]
    simp only [stays, dif_neg ended, keeps]

/-- Nothing read yet. -/
def Kept.unread : Kept := ⟨1, false, [], [], none⟩

/-- Ben's phone applied the store through slot 3, and Ana removed him. The floor
is sealed with key 3 and names nobody for it: kept slot 2 carries a copy of key
1 for his pair. The call answers that he was removed, and an empty laptop with
his code, which applied nothing, that it lacks key 3. -/
def benRemoved : Shared :=
  { floor := some ⟨1, 3, [], [], false⟩
    slot := fun n => if n = 2 then ⟨[1], [1], false, 1⟩ else ⟨[], [], false, 1⟩
    head := 4 }

/-- **A missing copy says removed only of a member the applied history has**:
a scan answers `removed` only past a floor, once it has read past the last
slot the installation applied, when neither that floor's copies nor the kept
slots' name the member for its key. -/
theorem removed_needs_the_applied_member (s : Shared) (installed : Installed) (kept next : Kept)
    (gone : restore s installed kept = some (.removed, next)) :
    installed.member = true ∧ installed.through < next.next ∧
      ∃ floor, s.floor = some floor ∧ (floor.names ++ next.named).contains floor.key = false := by
  induction kept using restore.induct s with
  | case1 kept found =>
    rw [restore, if_pos found] at gone
    cases gone
  | case2 kept lacks at_ more ih =>
    rw [restore, if_neg lacks] at gone
    simp only [show max kept.next s.first = at_ from rfl, dif_pos more] at gone
    exact ih gone
  | case3 kept lacks at_ ended =>
    rw [restore, if_neg lacks] at gone
    simp only [show max kept.next s.first = at_ from rfl, dif_neg ended] at gone
    injection gone with gone
    injection gone with answered same
    subst same
    simp only [answer] at answered
    split at answered
    · rename_i floor has
      split at answered
      · rename_i conditions
        simp only [Bool.and_eq_true, Bool.not_eq_true', decide_eq_true_eq] at conditions
        exact ⟨conditions.1.2, conditions.2, floor, has, conditions.1.1⟩
      · split at answered <;> cases answered
    · split at answered
      · cases answered
      · split at answered <;> cases answered

/-- Ben's phone, past `benRemoved`: it answers removed; an empty laptop, and a
phone whose applied slots the storage ends short of, lack key 3. -/
example :
    (restore benRemoved ⟨true, 3⟩ .unread).map (·.1) = some .removed ∧
      (restore benRemoved ⟨false, 0⟩ .unread).map (·.1) = some (.lacksKey 3) ∧
      (restore benRemoved ⟨true, 5⟩ .unread).map (·.1) = some (.lacksKey 3) := by
  simp [restore, benRemoved, Shared.found, Shared.opened, Shared.first, Kept.unread, Kept.reads,
    answer]

/-- Ben's old code on an empty laptop, after his keys were replaced and then he
was removed: kept slot 2 carries a copy of key 1 for his old pair, slot 3 a
copy of key 2 for his new one, and the floor's key 3 names him with no pair. -/
def benReplacedThenRemoved : Shared :=
  { floor := some ⟨1, 3, [], [], false⟩
    slot := fun n => if n = 2 then ⟨[1], [1], false, 1⟩
      else if n = 3 then ⟨[], [2], true, 1⟩ else ⟨[], [], false, 1⟩
    head := 3 }

/-- **Counterexample: a scan that forgets the key it opened answers
otherwise the second time.** The first scan opened key 1 and lacks key 3; kept
without that, the second finds no store key opened and a copy for another pair,
and reports a replacement. -/
theorem opened_key_forgotten_changes_answer :
    let installed : Installed := ⟨false, 0⟩
    restore benReplacedThenRemoved installed .unread =
        some (.lacksKey 3, ⟨4, true, [1], [1, 2], some 3⟩) ∧
      (restore benReplacedThenRemoved installed ⟨4, true, [], [1, 2], some 3⟩).map (·.1) =
        some .replaced := by
  simp [restore, benReplacedThenRemoved, Shared.found, Shared.opened, Shared.first, Kept.unread,
    Kept.reads, answer]

/-- **Counterexample: a scan from the position alone forgets what it read.**
Each scan below reads slots 1 to 3 and keeps slot 4 as its next. A scan from
that position with nothing else kept answers otherwise than the first: a
replacement that slot 1 showed becomes a missing store where there is no floor,
and a missing key where the floor names neither pair; and with no copy at all
and no floor, a missing key becomes a missing store. -/
theorem position_alone_changes_answer :
    let replaced : Shared := ⟨none, fun n => ⟨[], [], n == 1, 7⟩, 3⟩
    let past_floor : Shared := ⟨some ⟨1, 7, [], [], false⟩, replaced.slot, 3⟩
    let bare : Shared := ⟨none, fun _ => ⟨[], [], false, 7⟩, 3⟩
    let installed : Installed := ⟨false, 0⟩
    let position : Kept := ⟨4, false, [], [], none⟩
    (restore replaced installed .unread =
        some (.replaced, ⟨4, true, [], [], some 7⟩) ∧
      (restore replaced installed position).map (·.1) = some .noStore) ∧
    (restore past_floor installed .unread =
        some (.replaced, ⟨4, true, [], [], some 7⟩) ∧
      (restore past_floor installed position).map (·.1) = some (.lacksKey 7)) ∧
    (restore bare installed .unread =
        some (.lacksKey 7, ⟨4, false, [], [], some 7⟩) ∧
      (restore bare installed position).map (·.1) = some .noStore) := by
  simp [restore, Shared.found, Shared.opened, Shared.first, Kept.unread, Kept.reads, answer]

/-! ## A call on an installation that applied slots

An installation keeps what it applied: the pair its state binds the member to,
every pair its history bound, and whether it removed the member (coven.md
§13.1 step 2). A call on it that
holds no store key loads the applied slots again once its scan opens one. An
old pair may open no key rotated after its replacement, and past a floor no
key at all. So the call checks its pair against the applied bindings before it
looks for a key. -/

/-- A slot the installation applied: the key that sealed it, and the pair it
bound to the call's member, if it bound one. -/
structure InstalledSlot where
  key : Nat
  binds : Option Nat
  deriving DecidableEq

/-- The pair the applied slots bind the member to now. -/
def boundNow (applied : List InstalledSlot) : Option Nat :=
  (applied.filterMap InstalledSlot.binds).getLast?

/-- Whether an applied slot ever bound the member to `pair`. -/
def everBound (applied : List InstalledSlot) (pair : Nat) : Bool :=
  applied.any (fun slot => slot.binds == some pair)

/-- How a call ends on what its installation applied. -/
inductive Loaded where
  /-- The call's pair is an old one. -/
  | replaced
  /-- The call's pair is an old one, of a member since removed. -/
  | removed
  /-- No copy of the key `key` is for the call's pair. -/
  | lacksKey (key : Nat)
  /-- Every applied slot loads, and the forward read goes on. -/
  | readsOn
  deriving DecidableEq

/-- Load the slots in order with the keys the call's pair opens. -/
def load (opens : Nat → Bool) : List InstalledSlot → Loaded
  | [] => .readsOn
  | slot :: rest => if opens slot.key then load opens rest else .lacksKey slot.key

/-- What a call with `pair` makes of what its installation applied: an old
pair's answer from the bindings alone, and otherwise the load. `next` is the
pair a self-replacement keeps to install (§12.3), and `removed` says the
applied history removed the member. -/
def onApplied (opens : Nat → Bool) (pair : Nat) (next : Option Nat) (removed : Bool)
    (applied : List InstalledSlot) : Loaded :=
  if boundNow applied != some pair && boundNow applied != next && everBound applied pair then
    if removed then .removed else .replaced
  else load opens applied

/-- **An old pair is answered without any key.** The applied history binds the
member to a pair the call neither signs with nor is to install, and once bound
the call's pair: the call answers the removal or the replacement, whatever
keys the pair opens, none included. -/
theorem old_pair_answers_whatever_opens (opens : Nat → Bool) (pair : Nat) (next : Option Nat)
    (removed : Bool) (applied : List InstalledSlot)
    (bound : ∃ slot ∈ applied, slot.binds = some pair) (other : boundNow applied ≠ some pair)
    (notNext : boundNow applied ≠ next) :
    onApplied opens pair next removed applied = if removed then .removed else .replaced := by
  have once : everBound applied pair = true := by
    simpa [everBound, List.any_eq_true] using bound
  have another : (boundNow applied != some pair) = true := by
    simpa using other
  have unkept : (boundNow applied != next) = true := by
    simpa using notNext
  simp [onApplied, once, another, unkept]

/-- **A pair the applied history never bound gets no such answer**: it can be
newer than what the installation has applied, so the call goes on to load. -/
theorem never_bound_loads (opens : Nat → Bool) (pair : Nat) (next : Option Nat) (removed : Bool)
    (applied : List InstalledSlot) (never : ∀ slot ∈ applied, slot.binds ≠ some pair) :
    onApplied opens pair next removed applied = load opens applied := by
  have unbound : everBound applied pair = false := by
    simpa [everBound, List.any_eq_false] using never
  simp [onApplied, unbound]

/-- **A replacement applied and not yet installed passes**: the device goes on
to load, and installs the pair it kept (§12.3). -/
theorem uninstalled_pair_loads (opens : Nat → Bool) (pair : Nat) (next : Option Nat)
    (removed : Bool) (applied : List InstalledSlot) (kept : boundNow applied = next) :
    onApplied opens pair next removed applied = load opens applied := by
  simp [onApplied, kept]

/-- **Counterexample: loading the applied slots first hides the replacement.**
Slot 1 bound Ana's pair 1 and slot 2 her pair 2; key 2, rotated since, sealed
slot 3. A call with pair 1 that loads them before it looks at the bindings
reports the key it lacks. -/
theorem later_key_hides_replacement :
    let applied : List InstalledSlot := [⟨1, some 1⟩, ⟨1, some 2⟩, ⟨2, none⟩]
    let old := fun key : Nat => key == 1
    onApplied old 1 none false applied = .replaced ∧ load old applied = .lacksKey 2 := by
  decide

/-- **Counterexample: a binding to another pair doesn't say the call's pair is
old.** The installation stopped before it applied the replacement of pair 1
by pair 2: a call with pair 2 reads on. -/
theorem other_binding_alone_is_no_replacement :
    let applied : List InstalledSlot := [⟨1, some 1⟩]
    boundNow applied ≠ some 2 ∧ onApplied (fun _ => true) 2 none false applied = .readsOn := by
  decide

/-! ## A damaged slot

A scan reads only each slot's clear prefix. A kept slot whose prefix is
damaged stops the round there: the scan can't tell whether it holds this
member's copy, so it never reads past it. The scan applies nothing, so the
damage isn't the scan's to settle: a later floor carries the copies through
its `at`, and retention can delete the damaged slot. Going on, the next round
reads the floor again from the damaged slot (`goOn`); stopping for good at the
damage (`stopAt`) never finds a key a later floor carries
(`stop_strands_scan`, `deleted_damage_recovers`). -/

inductive Round where
  | advance (scan : Scan)
  | key
  | endOfSequence
  /-- The kept slot `slot`'s clear prefix is damaged. -/
  | damaged (slot : Nat)
  deriving DecidableEq

/-- One round over storage with `damaged` slots. -/
def readOrDamage (copy other damaged : Nat → Bool) (view : View) (scan : Scan) : Round :=
  if scan.key || !view.copies.isEmpty then .key
  else
    let past := scan.past || !view.others.isEmpty
    let next := max scan.scanned view.first
    if next ≤ view.head then
      if damaged next then .damaged next
      else if copy next then .key else .advance ⟨next + 1, false, past || other next⟩
    else .endOfSequence

/-- Without damage a round is `read`'s. -/
theorem readOrDamage_undamaged (copy other : Nat → Bool) (view : View) (scan : Scan) :
    readOrDamage copy other (fun _ => false) view scan =
      match read copy other view scan with
      | .advance next => .advance next
      | .key => .key
      | .endOfSequence _ => .endOfSequence := by
  simp only [readOrDamage, read]
  by_cases hk : (scan.key || !view.copies.isEmpty) = true
  · simp [hk]
  · by_cases hh : max scan.scanned view.first ≤ view.head
    · cases copy (max scan.scanned view.first) <;> simp [hk, hh]
    · simp [hk, hh]

/-- **A damaged slot is never read past.** A round that advances read a slot
that is not damaged; the scan passes no damaged slot at or above `first`. -/
theorem damaged_not_passed (copy other damaged : Nat → Bool) (view : View) (scan next : Scan)
    (advanced : readOrDamage copy other damaged view scan = .advance next) :
    next.scanned = max scan.scanned view.first + 1 ∧ damaged (max scan.scanned view.first) = false := by
  simp only [readOrDamage] at advanced
  by_cases hk : (scan.key || !view.copies.isEmpty) = true
  · simp only [hk, ite_true] at advanced
    cases advanced
  simp only [hk, ite_false, Bool.false_eq_true] at advanced
  by_cases hh : max scan.scanned view.first ≤ view.head
  · simp only [hh, ite_true] at advanced
    cases hd : damaged (max scan.scanned view.first)
    · cases hc : copy (max scan.scanned view.first)
      · simp only [hd, hc, ite_false, Bool.false_eq_true, Round.advance.injEq] at advanced
        exact ⟨by rw [← advanced], rfl⟩
      · simp only [hd, hc, ite_false, ite_true, Bool.false_eq_true] at advanced
        cases advanced
    · simp only [hd, ite_true] at advanced
      cases advanced
  · simp only [hh, ite_false] at advanced
    cases advanced

/-- Going on: after a damaged round the scan stays at that slot, and the next
round reads the floor again. A scan that starts again from an earlier slot
reaches the same one: the slots before it hold no copy and no damage. -/
def goOn (copy other damaged : Nat → Bool) (views : Nat → View) (round : Nat) (scan : Scan) :
    Nat → Round
  | 0 => .advance scan
  | fuel + 1 => match readOrDamage copy other damaged (views round) scan with
    | .advance next => goOn copy other damaged views (round + 1) next fuel
    | .damaged slot =>
      goOn copy other damaged views (round + 1) ⟨slot, false, scan.past⟩ fuel
    | result => result

/-- Stopping for good at the first damaged slot, as a durable block would. -/
def stopAt (copy other damaged : Nat → Bool) (views : Nat → View) (round : Nat) (scan : Scan) :
    Nat → Round
  | 0 => .advance scan
  | fuel + 1 => match readOrDamage copy other damaged (views round) scan with
    | .advance next => stopAt copy other damaged views (round + 1) next fuel
    | result => result

/-- **Counterexample: stopping at the damage strands the scan.** Dan's phone
scans from slot 1, one slot a round; slot 4 is damaged and his copy is at 6.
The floors of the first four rounds carry no copy for him; the one written
after his copy, captured through its `at`, does. Stopping at slot 4 keeps reporting it; going on, the
next round's floor read supplies his key. -/
theorem stop_strands_scan :
    let views : Nat → View := fun round => if round < 4 then ⟨1, 6, [], []⟩ else ⟨1, 7, [6], []⟩
    let damaged := fun slot => slot == 4
    let copy := fun slot => slot == 6
    let other := fun _ : Nat => false
    goOn copy other damaged views 0 ⟨1, false, false⟩ 5 = .key ∧
      ∀ fuel, 4 ≤ fuel →
        stopAt copy other damaged views 0 ⟨1, false, false⟩ fuel = .damaged 4 := by
  refine ⟨by decide, fun fuel enough => ?_⟩
  obtain ⟨n, rfl⟩ : ∃ n, fuel = n + 4 := ⟨fuel - 4, by omega⟩
  rfl

/-- Retention deletes the damaged slot: a later floor's `first` passes it.
Going on reads Dan's copy at 6; stopping still reports slot 4. -/
theorem deleted_damage_recovers :
    let views : Nat → View := fun round => if round < 4 then ⟨1, 6, [], []⟩ else ⟨5, 6, [], []⟩
    let other := fun _ : Nat => false
    goOn (fun slot => slot == 6) other (fun slot => slot == 4) views 0 ⟨1, false, false⟩ 6 = .key ∧
      stopAt (fun slot => slot == 6) other (fun slot => slot == 4) views 0 ⟨1, false, false⟩ 6 =
        .damaged 4 := by
  decide

inductive Outcome where
  | waiting
  | admitted
  | declined
  deriving DecidableEq

/-- What a check decides. Finding a key grants no authority: the key opens
only from the admission's own slot, so a check whose copies open has found
its admission, and the join publishes the store (§13.2). Whether that
admission counts is for the store's first load, which applies it
(`approved_eventually_admitted`); a refused one stops the store for good
(`FirstInstallation.refused_stops`), not the join. `reach` says the check
reached the shared location with the access the join has proven: a check
that could not has lost the join's access. Before the keys open that ends the
join, as an absent request does; once they have opened it is the published
store's lost access, which `reach` never touches (§13.2). The check takes
nothing from whether its scan met a copy for another pair (`Scan.past`): a
restore or an unlock, whose pair history bound before, reads such a copy as
its replacement (§13.1), and a join can't. -/
def outcome (key pending reach : Bool) : Outcome :=
  if key then .admitted
  else if !reach then .declined
  else if pending then .waiting
  else .declined

/-- A join whose copies opened never goes back to waiting for them: no outcome
waits for an entry that follows its copies. -/
theorem opened_never_waits (pending reach : Bool) : outcome true pending reach ≠ .waiting := by
  cases pending <;> cases reach <;> simp [outcome]

theorem approved_never_declined (pending reach : Bool) :
    outcome true pending reach = .admitted := by
  simp [outcome]

theorem real_decline : outcome false false true = .declined := by
  simp [outcome]

/-- Approved, then replaced, and retention moved the floor's `first` past both
admissions before the phone looked: the floor's key is one rotated since, with
a copy for the second pair at 9 and none for the first. The scan opens nothing
and the request is gone, so the join ends as declined, as every ended invite
does. While the first admission's slot is kept, its copy is found
(`approved_eventually_key`, whatever `other` is) and the store stops. -/
theorem replaced_past_the_floor_declines :
    run (fun _ => false) (fun slot => slot == 9) (fun _ => ⟨8, 10, [], [9]⟩) 0
        ⟨4, false, false⟩ 5 = .endOfSequence true ∧
      outcome false false true = .declined := by
  decide

/-- **A join that lost its access ends.** A check that cannot reach the shared
location before the keys open ends the join as declined, whether or not the
request is still there to find: nothing is left to wait for. -/
theorem lost_access_ends (pending : Bool) : outcome false pending false = .declined := by
  simp [outcome]

/-- Opened keys win over lost access: the admission is found, so the join is
a published store whatever the location does after. -/
theorem opened_wins_over_lost_access (pending : Bool) :
    outcome true pending false = .admitted := by
  simp [outcome]

/-- An applied admission admits its member; retention cannot undo it. Only a
later explicit removal can change this membership fact. -/
theorem approval_keeps_membership {S : Sig} (R : Rules S) (seq : Nat → Slot S)
    (member : S.Mem) (author device : S.Dev) (role : Role) (approval head : Nat)
    (positive : 0 < approval) (claimed : approval ≤ head)
    (entry : seq approval = .admin author (.admit member role device))
    (applied : Applied R seq approval)
    (notRemoved : ∀ k, approval < k → k ≤ head → ∀ d,
      seq k ≠ .admin d (.removeMember member)) :
    (ledgerAt R seq head).member member = true := by
  induction head with
  | zero => omega
  | succ head ih =>
    by_cases last : approval = head + 1
    · subst approval
      simp only [Applied, Nat.add_sub_cancel] at applied
      rw [ledgerAt_succ]
      simp only [ledgerStep, applied, ↓reduceIte, noteSlot_member]
      simp [entry, ledgerEffect, applyEntry]
    · have previous := ih (by omega) (fun k lower upper => notRemoved k lower (by omega))
      rw [ledgerAt_succ]
      unfold ledgerStep
      simp only [noteSlot_member]
      split
      · cases hs : seq (head + 1) with
        | admin d e =>
          cases e with
          | removeMember target =>
            have different : member ≠ target := by
              intro same
              subst target
              exact notRemoved (head + 1) (by omega) (by omega) d hs
            simpa [ledgerEffect, applyEntry, different] using previous
          | admit target role device =>
            simp [ledgerEffect, applyEntry, previous]
          | _ => simpa [ledgerEffect, applyEntry] using previous
        | _ => simpa [ledgerEffect] using previous
      · exact previous

/-- Compose the scan with the existing authenticated floor/suffix reader.
The admission remains current at the head, with the device it registered;
later removal is not an invitation rejection. Reader cryptography and the
exact approver check are its boundary. -/
theorem approved_eventually_admitted {S : Sig} (R : Rules S)
    {st : Store S} {seq : Nat → Slot S} (good : Good R st seq) (audience : S.Aud)
    (member : S.Mem) (author device : S.Dev) (role : Role) (binding : Nat)
    (bindingPositive : 0 < binding) (bindingClaimed : binding ≤ st.head)
    (entry : seq binding = .admin author (.admit member role device))
    (applied : Applied R seq binding)
    (notRemoved : ∀ k, binding < k → k ≤ st.head → ∀ d,
      seq k ≠ .admin d (.removeMember member))
    (copy other : Nat → Bool) (first head capturedAt : Nat → Nat) (approval : Nat)
    (positive : 0 < approval) (yes : copy approval = true)
    (claimed : ∀ round, approval ≤ head round)
    (covered : ∀ round, first round ≤ capturedAt round + 1)
    (scan : Scan) (unread : scan.scanned ≤ approval) :
    run copy other (fun r => view copy other (first r) (head r) (capturedAt r)) 0 scan
        (approval + 1 - scan.scanned) = .key ∧
    ∃ reader, ReadSteps R audience true st
      ⟨st.floor.covers audience, ledgerAt R seq (st.floor.covers audience),
        audAt R seq audience (st.floor.covers audience), rowsAt R seq audience (st.floor.covers audience),
        fun _ => none⟩ reader ∧ reader.pos = st.head ∧ reader.ledger.member member = true ∧
      reader.ledger.deviceOf device = some member := by
  refine ⟨approved_eventually_key copy other first head capturedAt approval positive yes claimed
    covered 0 scan unread, ?_⟩
  obtain ⟨reader, steps, position, state⟩ := joiner_reaches_head R good audience
  have ledger : reader.ledger = ledgerAt R seq st.head := congrArg Prod.fst state
  have registered : (ledgerAt R seq binding).deviceOf device = some member := by
    rw [applied_ledger R seq bindingPositive applied, entry]
    simp [ledgerEffect, applyEntry]
  exact ⟨reader, steps, position, by
    rw [ledger]
    exact approval_keeps_membership R seq member author device role binding st.head
      bindingPositive bindingClaimed entry applied notRemoved, by
    rw [ledger]
    exact deviceOf_stays R seq binding registered st.head bindingClaimed⟩

end CovenSequence.JoinScan
