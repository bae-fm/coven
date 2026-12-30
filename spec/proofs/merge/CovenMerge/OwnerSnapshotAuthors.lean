import CovenMerge.Ownership

/-! What a snapshot proves of an owned row, and why a device that loaded one
can write the next (§9.6, §16.2, format D7.5).

A snapshot makes *claims*: that a write created a row, or set a present cell to
a value. For a table with owners, the loader requires each claim to be shown by
leaves opened from trees whose roots signed history fixes. Two kinds of source
have such a tree: a write, whose author signed its root, and a schema raise,
whose signer attested the claims of the tables it gave owners, in the raise's
announcement. Nothing exempts the claims of the snapshot's own signer.

A claim is shown by one leaf that names it, or, for a late write that the app's
converters changed, by the leaves of the change they converted. `History.shows`
is that reading. One source's leaves may be opened in several multiproofs.

* `loaded_device_writes_next`: a device that loaded an accepted snapshot
  writes one that loads, whoever signed the one it loaded, however many writes
  it received, records it forgot and raises it made since, and whenever a
  table got its owners.
* `owner_true`: an accepted claim in an owned table is shown by leaves that the
  write it names signed, or that the signer of a raise that gave that table its
  owners attested.
* `bounded_run_is_whole`: the loader converts a change only from a run of its
  leaves with no leaf of the change beside it, and such a run is the whole
  change.
* `claimed_run_is_whole`: the same holds of the positions a snapshot claims,
  when the openings of one write claim one tree shape.

The claims are read from the leaves the sources signed, so these results assume
that a present cell holds what `shows` reads for its write, or what a raise
attested. -/
namespace CovenMerge.Ownership.SnapshotAuthors

open CovenStorage.RowAuthorship

/-- Who fixes a tree's root. -/
inductive Source (WriteId Raise : Type) where
  | write (id : WriteId)
  | raise (entry : Raise)
  deriving DecidableEq, Repr

/-- The signed history a loader checks evidence against. -/
structure History (WriteId Raise Claim Leaf Table Digest : Type) (h : Hashing Leaf Digest) where
  /-- The write a claim says created the row or set the cell. Its member is
  the row's owner when the claim is a creation. -/
  writer : Claim → WriteId
  table : Claim → Table
  /-- The raise gave the table its owners: it had none before the raise and
  has them at the version the raise selects. -/
  gave : Raise → Table → Prop
  /-- These leaves of a source's tree show the claim. -/
  shows : Source WriteId Raise → List Leaf → Claim → Prop
  /-- What a write's author, or a raise's signer, actually signed. -/
  signed : Source WriteId Raise → Tree Leaf → Prop
  /-- A root the history holds for a source: in the write's signed header, or
  in the announcement of an applied raise. -/
  anchored : Source WriteId Raise → Digest → Prop
  one_root : ∀ s d e, anchored s d → anchored s e → d = e
  unforgeable : ∀ s d, anchored s d → ∃ t, signed s t ∧ d = root h t

variable {WriteId Raise Claim Leaf Table Digest : Type} {h : Hashing Leaf Digest}

/-- The claims a source can prove: a write its own, a raise those of the
tables it gave owners. -/
def Speaks (H : History WriteId Raise Claim Leaf Table Digest h) :
    Source WriteId Raise → Claim → Prop
  | .write w, c => H.writer c = w
  | .raise r, c => H.gave r (H.table c)

/-- One multiproof of a source's tree, as a snapshot carries it and a device
keeps it. -/
abbrev Opening (WriteId Raise Leaf Digest : Type) := Source WriteId Raise × Proof Leaf Digest

/-- The loader's check of one claim against the openings of one source. -/
def Supports (H : History WriteId Raise Claim Leaf Table Digest h)
    (openings : List (Opening WriteId Raise Leaf Digest)) (c : Claim)
    (s : Source WriteId Raise) (ls : List Leaf) : Prop :=
  Speaks H s c ∧ ls ≠ [] ∧ H.shows s ls c ∧
    ∀ l ∈ ls, ∃ p, (s, p) ∈ openings ∧ H.anchored s (proofRoot h p) ∧ l ∈ revealed p

def Proven (H : History WriteId Raise Claim Leaf Table Digest h)
    (openings : List (Opening WriteId Raise Leaf Digest)) (c : Claim) : Prop :=
  ∃ s ls, Supports H openings c s ls

/-- What a loader accepts, where `owned` are the tables with owners at the
snapshot's version. -/
def Accepts (H : History WriteId Raise Claim Leaf Table Digest h) (owned : Table → Prop)
    (claims : List Claim) (evidence : List (Opening WriteId Raise Leaf Digest)) : Prop :=
  ∀ c ∈ claims, owned (H.table c) → Proven H evidence c

/-- The evidence a snapshot carries: what the device keeps, each opening pruned
to the leaves it needs. -/
def carry (h : Hashing Leaf Digest) (needed : Leaf → Bool)
    (held : List (Opening WriteId Raise Leaf Digest)) :
    List (Opening WriteId Raise Leaf Digest) :=
  held.map fun o => (o.1, retain h needed o.2)

/-- A device's claims and the openings it keeps, by how it came to them. -/
inductive Device (H : History WriteId Raise Claim Leaf Table Digest h) :
    (Table → Prop) → List Claim → List (Opening WriteId Raise Leaf Digest) → Prop where
  /-- It loaded a snapshot, and keeps its openings. Nothing says who signed
  the snapshot. -/
  | loaded {owned claims evidence} : Accepts H owned claims evidence →
      Device H owned claims evidence
  /-- It received a write whole, this device's own included, and can open any
  of its leaves. Its claims are now some of the old ones and of the write's. -/
  | received {owned claims held} (w : WriteId) (t : Tree Leaf) (after new : List Claim) :
      Device H owned claims held →
      H.anchored (.write w) (root h t) →
      (∀ c ∈ new, H.writer c = w ∧
        ∃ ls, ls ≠ [] ∧ H.shows (.write w) ls c ∧ ∀ l ∈ ls, l ∈ leaves t) →
      (∀ c ∈ after, c ∈ claims ∨ c ∈ new) →
      Device H owned after ((.write w, prune h (fun _ => true) t) :: held)
  /-- It raised the store, giving `owned'` their owners, and keeps what it
  attested for the tables that had none. -/
  | raised {owned claims held} (owned' : Table → Prop)
      (attested : List (Opening WriteId Raise Leaf Digest)) :
      Device H owned claims held →
      (∀ c ∈ claims, owned' (H.table c) → ¬ owned (H.table c) → Proven H attested c) →
      Device H owned' claims (attested ++ held)
  /-- It forgot openings, keeping each whose source speaks for a claim it
  still makes (§16.7). -/
  | forgot {owned claims held} (kept : List (Opening WriteId Raise Leaf Digest)) :
      Device H owned claims held →
      (∀ o ∈ held, ∀ c ∈ claims, Speaks H o.1 c → o ∈ kept) →
      Device H owned claims kept

/-- Proof from some openings is proof from more of them. -/
theorem proven_mono (H : History WriteId Raise Claim Leaf Table Digest h)
    {few more : List (Opening WriteId Raise Leaf Digest)} (within : ∀ o ∈ few, o ∈ more)
    {c : Claim} (proven : Proven H few c) : Proven H more c := by
  obtain ⟨s, ls, speaks, some, shows, opened⟩ := proven
  refine ⟨s, ls, speaks, some, shows, fun l mem => ?_⟩
  obtain ⟨p, held, anchored, revealed⟩ := opened l mem
  exact ⟨p, within _ held, anchored, revealed⟩

/-- Leaves of a tree with an anchored root prove, opened whole, each claim its
source speaks for that they show. -/
theorem whole_tree_proves (H : History WriteId Raise Claim Leaf Table Digest h)
    (s : Source WriteId Raise) (t : Tree Leaf) (anchored : H.anchored s (root h t))
    (c : Claim) (speaks : Speaks H s c) (ls : List Leaf) (some : ls ≠ [])
    (shows : H.shows s ls c) (present : ∀ l ∈ ls, l ∈ leaves t) :
    Proven H [(s, prune h (fun _ => true) t)] c := by
  refine ⟨s, ls, speaks, some, shows, fun l mem => ?_⟩
  refine ⟨_, List.mem_singleton_self _, by simpa [prune_root] using anchored, ?_⟩
  exact (multiproof_complete h (fun _ => true) t l).mpr ⟨present l mem, rfl⟩

/-- A raise's attestation proves each claim a leaf of it names, of a table the
raise gave owners, whatever its write was. -/
theorem attestation_proves (H : History WriteId Raise Claim Leaf Table Digest h) (r : Raise)
    (t : Tree Leaf) (anchored : H.anchored (.raise r) (root h t)) (c : Claim) (l : Leaf)
    (names : H.shows (.raise r) [l] c) (present : l ∈ leaves t) (gave : H.gave r (H.table c)) :
    Proven H [(.raise r, prune h (fun _ => true) t)] c :=
  whole_tree_proves H _ t anchored c gave [l] (by simp) names (by simpa using present)

/-- A device can prove each claim it makes in a table with owners. -/
theorem device_proves (H : History WriteId Raise Claim Leaf Table Digest h) {owned claims held}
    (device : Device H owned claims held) : Accepts H owned claims held := by
  induction device with
  | loaded accepted => exact accepted
  | received w t after new _ anchored fresh within ih =>
    intro c present isOwned
    rcases within c present with old | added
    · exact proven_mono H (fun _ mem => List.mem_cons_of_mem _ mem) (ih c old isOwned)
    · obtain ⟨writer, ls, some, shows, leaf⟩ := fresh c added
      refine proven_mono H (fun o mem => ?_)
        (whole_tree_proves H _ t anchored c writer ls some shows leaf)
      rw [List.mem_singleton.mp mem]
      exact List.mem_cons_self
  | @raised owned claims held owned' attested _ new ih =>
    intro c present isOwned
    by_cases before : owned (H.table c)
    · exact proven_mono H (fun _ mem => List.mem_append_right _ mem) (ih c present before)
    · exact proven_mono H (fun _ mem => List.mem_append_left _ mem) (new c present isOwned before)
  | forgot kept _ keeps ih =>
    intro c present isOwned
    obtain ⟨s, ls, speaks, some, shows, opened⟩ := ih c present isOwned
    refine ⟨s, ls, speaks, some, shows, fun l mem => ?_⟩
    obtain ⟨p, held, anchored, revealed⟩ := opened l mem
    exact ⟨p, keeps _ held c present speaks, anchored, revealed⟩

/-- **A device that loaded a snapshot can write the next one.** It prunes what
it keeps to the leaves of one support of each claim that has one. Each claim in
a table with owners has one, so the snapshot loads, and its loader is a
`Device` again. -/
theorem loaded_device_writes_next (H : History WriteId Raise Claim Leaf Table Digest h)
    {owned claims held} (device : Device H owned claims held) (needed : Leaf → Bool)
    (keeps : ∀ c ∈ claims, owned (H.table c) → Proven H held c →
      ∃ s ls, Supports H held c s ls ∧ ∀ l ∈ ls, needed l = true) :
    Accepts H owned claims (carry h needed held) := by
  intro c present isOwned
  obtain ⟨s, ls, ⟨speaks, some, shows, opened⟩, kept⟩ :=
    keeps c present isOwned (device_proves H device c present isOwned)
  refine ⟨s, ls, speaks, some, shows, fun l mem => ?_⟩
  obtain ⟨p, held, anchored, revealed⟩ := opened l mem
  refine ⟨_, List.mem_map.mpr ⟨(s, p), held, rfl⟩, by simpa [retain_root] using anchored, ?_⟩
  exact (retain_revealed h needed p l).mpr ⟨revealed, kept l mem⟩

/-- **A snapshot cannot invent authorship, its signer's included.** A claim a
loader accepts in a table with owners is shown by leaves of one tree that the
write it names signed, or that the signer of a raise that gave the table its
owners attested. -/
theorem owner_true (H : History WriteId Raise Claim Leaf Table Digest h) (owned : Table → Prop)
    (claims : List Claim) (evidence : List (Opening WriteId Raise Leaf Digest))
    (accepted : Accepts H owned claims evidence) (c : Claim) (present : c ∈ claims)
    (isOwned : owned (H.table c)) :
    ∃ s t ls, Speaks H s c ∧ H.signed s t ∧ H.shows s ls c ∧ ∀ l ∈ ls, l ∈ leaves t := by
  obtain ⟨s, ls, speaks, some, shows, opened⟩ := accepted c present isOwned
  obtain ⟨first, rest, rfl⟩ := List.exists_cons_of_ne_nil some
  obtain ⟨p, _, anchored, _⟩ := opened first List.mem_cons_self
  obtain ⟨t, signed, digest⟩ := H.unforgeable s _ anchored
  refine ⟨s, t, _, speaks, signed, shows, fun l mem => ?_⟩
  obtain ⟨q, _, other, revealed⟩ := opened l mem
  exact revealed_authentic h q t ((H.one_root s _ _ other anchored).trans digest) l revealed

/-- The leaves of one change stand together in its tree. A run of them from
`start` to `last`, with no leaf of the change on either side, is all of them. -/
theorem bounded_run_is_whole (change : Nat → Prop) (start last : Nat)
    (together : ∀ i j k, i ≤ j → j ≤ k → change i → change k → change j)
    (first : change start) (final : change last)
    (before : ∀ i, i + 1 = start → ¬ change i) (after : ¬ change (last + 1))
    (i : Nat) (inside : change i) : start ≤ i ∧ i ≤ last := by
  constructor
  · apply Classical.byContradiction
    intro earlier
    exact before (start - 1) (by omega)
      (together i (start - 1) start (by omega) (by omega) inside first)
  · apply Classical.byContradiction
    intro later
    exact after (together last (last + 1) i (by omega) (by omega) final inside)

/-- **A loader that requires one shape of a write's openings reads whole
changes.** `stands` places each claimed position in the signed tree
(`opened_stands`). A run of claimed positions that stand for leaves of one
change, bounded on each side by the end of the claimed tree or by a position
that stands for a leaf of no such change, stands for all of its leaves. -/
theorem claimed_run_is_whole (s : Shape) (t : Tree Leaf) (change : Nat → Prop)
    (together : ∀ i j k, i ≤ j → j ≤ k → change i → change k → change j)
    (signed : ∀ j, change j → j < (leaves t).length) (start n : Nat)
    (run : ∀ k, k ≤ n → ∃ j, stands s t (start + k) = some j ∧ change j)
    (before : start = 0 ∨
      ∃ i j, i + 1 = start ∧ stands s t i = some j ∧ ¬ change j)
    (after : start + n + 1 = s.size ∨
      ∃ j, stands s t (start + n + 1) = some j ∧ ¬ change j)
    (j : Nat) (inside : change j) : ∃ k, k ≤ n ∧ stands s t (start + k) = some j := by
  obtain ⟨first, begins, _⟩ := run 0 (Nat.zero_le _)
  rw [Nat.add_zero] at begins
  have along : ∀ k, k ≤ n → stands s t (start + k) = some (first + k) := by
    intro k
    induction k with
    | zero => intro _; simpa using begins
    | succ k ih =>
      intro within
      obtain ⟨m, here, _⟩ := run (k + 1) within
      have step := stands_next s t (start + k) _ m (ih (by omega)) here
      rw [here, step, Nat.add_assoc]
  have changes : ∀ k, k ≤ n → change (first + k) := by
    intro k within
    obtain ⟨m, here, member⟩ := run k within
    rw [along k within] at here
    exact Option.some.inj here ▸ member
  have left : ∀ i, i + 1 = first → ¬ change i := by
    intro i adjacent member
    rcases before with zero | ⟨p, q, neighbour, at_, outside⟩
    · subst zero
      have := stands_first s t first begins
      omega
    · subst neighbour
      have step := stands_next s t p q first at_ begins
      have same : i = q := by omega
      exact outside (same ▸ member)
  have right : ¬ change (first + n + 1) := by
    intro member
    have final := along n (Nat.le_refl n)
    rcases after with end_ | ⟨q, at_, outside⟩
    · have last : s.size - 1 = start + n := by omega
      have := stands_last s t (first + n) (last ▸ final)
      have := signed _ member
      omega
    · have step := stands_next s t (start + n) _ q final at_
      exact outside (step ▸ member)
  have bounds := bounded_run_is_whole change first (first + n) together
    (by simpa using changes 0 (Nat.zero_le _)) (changes n (Nat.le_refl n)) left right j inside
  refine ⟨j - first, by omega, ?_⟩
  rw [along (j - first) (by omega)]
  congr 1
  omega

end CovenMerge.Ownership.SnapshotAuthors
