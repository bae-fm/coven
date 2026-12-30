import CovenMerge.Ownership

/-! What a snapshot proves of an owned row, and why a device that loaded one
can write the next (§9.6, §16.2, format D7.5).

A snapshot makes *claims*: that a write created a row, or set a present cell to
a value. For a table with owners, the loader requires each claim to be shown by
leaves opened from trees whose roots signed history fixes. Two kinds of source
have such a tree: a write, whose author signed its root, and a schema raise,
whose signer attested claims in the raise's announcement: those of the tables
it gave owners, and, in a table that had owners before it, those of the
signer's own migration writes. A migration write proves no claim itself: its
header alone says nothing of the rows it changed. Nothing exempts the claims of
the snapshot's own signer.

A claim is shown by one leaf that names it, or, for a late write that the app's
converters changed, by the leaves of the change they converted. `History.shows`
is that reading. One source's leaves may be opened in several multiproofs.

* `loaded_device_writes_next`: a device that loaded an accepted snapshot
  writes one that loads, whoever signed the one it loaded, however many writes
  it received, records it forgot, migrations it ran and raises it made since,
  and whenever a table got its owners, once no claim of its own migration
  writes waits for a raise.
* `owner_true`: an accepted claim in an owned table is shown by leaves that the
  write it names signed, or that the signer of a raise attested who speaks for
  the claim.
* `migration_claim_attested`: an accepted claim of a migration write is shown by
  leaves that the signer of a raise attested.
* `attested_before_owners_is_signers_migration`: a raise speaks for a claim of a
  table that it didn't give its owners only when the claim is of a migration
  write of its signer's device.
* `bounded_run_is_whole`: the loader converts a change only from a run of its
  leaves with no leaf of the change beside it, and such a run is the whole
  change.
* `claimed_run_is_whole`: the same holds of the positions a snapshot claims,
  when the openings of one write claim one tree shape.

The claims are read from the leaves the sources signed, so these results assume
that a present cell holds what `shows` reads for its write, or what a raise
attested. A device keeps the signed header that says which write is a migration
write; the model has that as a fact of history. -/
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
  /-- The table had owners before the raise and has them at the version the
  raise selects. -/
  had : Raise → Table → Prop
  /-- The write is a migration write, as its signed header says. -/
  migration : WriteId → Prop
  /-- The write is by the device that signed the raise. -/
  bySigner : Raise → WriteId → Prop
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

/-- The claims a source can prove. A write proves its own, unless it is a
migration write. A raise proves those of the tables it gave owners, and, in a
table that had owners before it, those of a migration write of its signer's
device. -/
def Speaks (H : History WriteId Raise Claim Leaf Table Digest h) :
    Source WriteId Raise → Claim → Prop
  | .write w, c => H.writer c = w ∧ ¬ H.migration w
  | .raise r, c => H.gave r (H.table c) ∨
      H.had r (H.table c) ∧ H.migration (H.writer c) ∧ H.bySigner r (H.writer c)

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

/-- A device's claims, those of them that wait for a raise, and the openings it
keeps, by how it came to them. A claim waits while it names a migration write
of this device that no raise has attested: the device writes no snapshot of an
audience in that state (§18.5). -/
inductive Device (H : History WriteId Raise Claim Leaf Table Digest h) :
    (Table → Prop) → List Claim → (Claim → Prop) →
      List (Opening WriteId Raise Leaf Digest) → Prop where
  /-- It loaded a snapshot, and keeps its openings. Nothing says who signed
  the snapshot. Nothing it had before waits any more. -/
  | loaded {owned claims evidence} : Accepts H owned claims evidence →
      Device H owned claims (fun _ => False) evidence
  /-- It received a write whole, this device's own included, and can open any
  of its leaves. Its claims are now some of the old ones and of the write's. A
  migration write it receives carries no row changes. -/
  | received {owned claims waiting held} (w : WriteId) (t : Tree Leaf) (after new : List Claim) :
      Device H owned claims waiting held →
      H.anchored (.write w) (root h t) →
      ¬ H.migration w →
      (∀ c ∈ new, H.writer c = w ∧
        ∃ ls, ls ≠ [] ∧ H.shows (.write w) ls c ∧ ∀ l ∈ ls, l ∈ leaves t) →
      (∀ c ∈ after, c ∈ claims ∨ c ∈ new) →
      Device H owned after waiting ((.write w, prune h (fun _ => true) t) :: held)
  /-- It ran a migration, whose write `w` made some of its claims now. It keeps
  nothing that proves them. -/
  | migrated {owned claims waiting held} (w : WriteId) (after : List Claim) :
      Device H owned claims waiting held →
      H.migration w →
      (∀ c ∈ after, c ∈ claims ∨ H.writer c = w) →
      Device H owned after (fun c => waiting c ∨ H.writer c = w) held
  /-- It raised, giving `owned'` their owners, with `t` the tree it attested: a
  leaf of it names each claim that nothing proved, of a table that had no
  owners or of a migration write that waited. -/
  | raised {owned claims waiting held} (r : Raise) (t : Tree Leaf) (owned' : Table → Prop) :
      Device H owned claims waiting held →
      H.anchored (.raise r) (root h t) →
      (∀ c ∈ claims, owned' (H.table c) → ¬ owned (H.table c) ∨ waiting c →
        Speaks H (.raise r) c ∧ ∃ l ∈ leaves t, H.shows (.raise r) [l] c) →
      Device H owned' claims (fun _ => False) ((.raise r, prune h (fun _ => true) t) :: held)
  /-- It forgot openings, keeping each whose source speaks for a claim it
  still makes (§16.7). -/
  | forgot {owned claims waiting held} (kept : List (Opening WriteId Raise Leaf Digest)) :
      Device H owned claims waiting held →
      (∀ o ∈ held, ∀ c ∈ claims, Speaks H o.1 c → o ∈ kept) →
      Device H owned claims waiting kept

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

/-- A raise's attestation proves each claim that the raise speaks for and a
leaf of it names. -/
theorem attestation_proves (H : History WriteId Raise Claim Leaf Table Digest h) (r : Raise)
    (t : Tree Leaf) (anchored : H.anchored (.raise r) (root h t)) (c : Claim) (l : Leaf)
    (names : H.shows (.raise r) [l] c) (present : l ∈ leaves t)
    (speaks : Speaks H (.raise r) c) :
    Proven H [(.raise r, prune h (fun _ => true) t)] c :=
  whole_tree_proves H _ t anchored c speaks [l] (by simp) names (by simpa using present)

/-- A device can prove each claim it makes in a table with owners and that waits
for no raise. -/
theorem device_proves (H : History WriteId Raise Claim Leaf Table Digest h)
    {owned claims waiting held} (device : Device H owned claims waiting held) :
    ∀ c ∈ claims, owned (H.table c) → ¬ waiting c → Proven H held c := by
  induction device with
  | loaded accepted => exact fun c present isOwned _ => accepted c present isOwned
  | received w t after new _ anchored whole fresh within ih =>
    intro c present isOwned ready
    rcases within c present with old | added
    · exact proven_mono H (fun _ mem => List.mem_cons_of_mem _ mem) (ih c old isOwned ready)
    · obtain ⟨writer, ls, some, shows, leaf⟩ := fresh c added
      refine proven_mono H (fun o mem => ?_)
        (whole_tree_proves H _ t anchored c ⟨writer, whole⟩ ls some shows leaf)
      rw [List.mem_singleton.mp mem]
      exact List.mem_cons_self
  | migrated w after _ _ within ih =>
    intro c present isOwned ready
    rcases within c present with old | made
    · exact ih c old isOwned (fun waited => ready (.inl waited))
    · exact absurd (.inr made) ready
  | @raised owned claims waiting held r t owned' _ anchored attests ih =>
    intro c present isOwned _
    by_cases before : owned (H.table c) ∧ ¬ waiting c
    · exact proven_mono H (fun _ mem => List.mem_cons_of_mem _ mem)
        (ih c present before.1 before.2)
    · have needed : ¬ owned (H.table c) ∨ waiting c := by
        by_cases had : owned (H.table c)
        · exact .inr (Classical.byContradiction fun ready => before ⟨had, ready⟩)
        · exact .inl had
      obtain ⟨speaks, l, leaf, names⟩ := attests c present isOwned needed
      refine proven_mono H (fun o mem => ?_)
        (attestation_proves H r t anchored c l names leaf speaks)
      rw [List.mem_singleton.mp mem]
      exact List.mem_cons_self
  | forgot kept _ keeps ih =>
    intro c present isOwned ready
    obtain ⟨s, ls, speaks, some, shows, opened⟩ := ih c present isOwned ready
    refine ⟨s, ls, speaks, some, shows, fun l mem => ?_⟩
    obtain ⟨p, held, anchored, revealed⟩ := opened l mem
    exact ⟨p, keeps _ held c present speaks, anchored, revealed⟩

/-- **A device that loaded a snapshot can write the next one.** Once no claim
waits for a raise, it prunes what it keeps to the leaves of one support of each
claim that has one. Each claim in a table with owners has one, so the snapshot
loads, and its loader is a `Device` again. -/
theorem loaded_device_writes_next (H : History WriteId Raise Claim Leaf Table Digest h)
    {owned claims waiting held} (device : Device H owned claims waiting held)
    (ready : ∀ c ∈ claims, ¬ waiting c) (needed : Leaf → Bool)
    (keeps : ∀ c ∈ claims, owned (H.table c) → Proven H held c →
      ∃ s ls, Supports H held c s ls ∧ ∀ l ∈ ls, needed l = true) :
    Accepts H owned claims (carry h needed held) := by
  intro c present isOwned
  obtain ⟨s, ls, ⟨speaks, some, shows, opened⟩, kept⟩ :=
    keeps c present isOwned (device_proves H device c present isOwned (ready c present))
  refine ⟨s, ls, speaks, some, shows, fun l mem => ?_⟩
  obtain ⟨p, held, anchored, revealed⟩ := opened l mem
  refine ⟨_, List.mem_map.mpr ⟨(s, p), held, rfl⟩, by simpa [retain_root] using anchored, ?_⟩
  exact (retain_revealed h needed p l).mpr ⟨revealed, kept l mem⟩

/-- **A snapshot cannot invent authorship, its signer's included.** A claim a
loader accepts in a table with owners is shown by leaves of one tree that a
source that speaks for it signed. -/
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

/-- **A claim of a migration write is the statement of a raise's signer.** A
loader accepts one only when it is shown by leaves that the signer of a raise
that speaks for it attested. -/
theorem migration_claim_attested (H : History WriteId Raise Claim Leaf Table Digest h)
    (owned : Table → Prop) (claims : List Claim)
    (evidence : List (Opening WriteId Raise Leaf Digest))
    (accepted : Accepts H owned claims evidence) (c : Claim) (present : c ∈ claims)
    (isOwned : owned (H.table c)) (migration : H.migration (H.writer c)) :
    ∃ r t ls, Speaks H (.raise r) c ∧ H.signed (.raise r) t ∧ H.shows (.raise r) ls c ∧
      ∀ l ∈ ls, l ∈ leaves t := by
  obtain ⟨s, t, ls, speaks, signed, shows, within⟩ :=
    owner_true H owned claims evidence accepted c present isOwned
  cases s with
  | write w => exact absurd (speaks.1 ▸ migration) speaks.2
  | raise r => exact ⟨r, t, ls, speaks, signed, shows, within⟩

/-- A raise speaks for a claim of a table that it didn't give its owners only
when the claim is of a migration write of its signer's device. -/
theorem attested_before_owners_is_signers_migration
    (H : History WriteId Raise Claim Leaf Table Digest h) (r : Raise) (c : Claim)
    (speaks : Speaks H (.raise r) c) (existing : ¬ H.gave r (H.table c)) :
    H.had r (H.table c) ∧ H.migration (H.writer c) ∧ H.bySigner r (H.writer c) :=
  speaks.resolve_left existing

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
