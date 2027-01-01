import CovenSequence.ComputerAccess

/-!
# The keeping computer's agreement to a phone's vouch (§20.2)

A phone vouches at a relay for the computer that keeps its store, and the relay
asks the computer whether it agrees. The computer's history names devices, and the
relay names a phone by its key. So a phone gives the computer its key's id, and the
computer's file has the devices that gave it (`givers`). The relay lists the valid
vouches as the computer connects and after each change. Once no device of a listed
key is in the store, the computer withdraws its agreement.

* `reset_keeps_place`: a phone that resets itself stays in, so its vouch goes on.
  `stopped_is_out`: a device that is gone for good, with no other registered in its
  place, is out.
* `agrees_for_a_device_in`, `withdraws_for_none_in`: the computer agrees for a key
  that a device gave which the applied history has in, and it withdraws no agreement
  to such a key. `given_again_keeps`: a phone that is in and gives its key again after
  a damaged file keeps its vouch.
* `next_list_withdraws`: from each state, whatever brought the history there, a
  slot, a reload or the load of a snapshot, and with a damaged file too, the relay's
  next list leads to a relay with no vouch by a key that has no device in.
* `standing_vouch_not_denied`: the computer tells no phone that its vouch is over while
  the vouch stands or the agreement to it is on its way. `ended_vouch_denied`: once a
  list had a vouch and a later one hasn't, the phone hears that it is over.
* `last_agreement_stands`: a phone that left and paired again vouches at once. The
  relay acts on the computer's messages in their order, so a withdrawal that is
  still on its way ends nothing that the computer agreed to after it.
-/
namespace CovenSequence.RelayAgreement

open ComputerAccess

/-! ## Which devices are in -/

/-- The applied history, with the devices that were registered in the place of each.
Several may name the same one. -/
structure History where
  state : State
  heirs : Nat → List Nat

/-- Whether the entry registers a device in the place of `old`, which is of the same
member. -/
def takesPlace (s : State) (old : Nat) : Entry → Option Nat
  | .register m d (some replaced) keeps =>
      if s.counts (.register m d (some replaced) keeps) ∧ replaced = old ∧
          (s.owner old).any (fun o => o.1 == m) then some d
      else none
  | _ => none

/-- Apply the entry of the next slot. -/
def History.apply (h : History) (e : Entry) : History :=
  { state := h.state.apply e
    heirs := fun old => (takesPlace h.state old e).toList ++ h.heirs old }

/-- A device is in while it is registered and not gone for good, or while a device
that was registered in its place is in. -/
inductive In (h : History) : Nat → Prop
  | self {d : Nat} : (h.state.owner d).isSome → h.state.stop d = none → In h d
  | heir {d new : Nat} : (h.state.owner d).isSome → new ∈ h.heirs d → In h new → In h d

/-- **A phone that resets itself stays in.** Its new registration names the one that
it replaces, and the key that the phone gave before stays one of a device that is
in. -/
theorem reset_keeps_place {h : History} (g : Good h.state) {m d new at_ : Nat} {keeps : Bool}
    (owner : h.state.owner d = some (m, at_))
    (counts : h.state.counts (.register m new (some d) keeps) = true) :
    In (h.apply (.register m new (some d) keeps)) d := by
  have fresh : h.state.owner new = none := by
    simp only [State.counts, Bool.and_eq_true, Option.isNone_iff_eq_none] at counts
    exact counts.1.2
  have other : d ≠ new := by rintro rfl; simp [fresh] at owner
  have unstopped : h.state.stop new = none := by
    cases s : h.state.stop new with
    | none => rfl
    | some k => have := g.stopOwned new k s; simp [fresh] at this
  refine .heir (new := new) ?_ ?_ (.self ?_ ?_)
  · simp [History.apply, owner_kept owner]
  · simp [History.apply, takesPlace, counts, owner]
  · simp [History.apply, State.apply, counts, State.effect]
  · simp [History.apply, State.apply, counts, State.effect, fresh, unstopped]

/-- A device that is gone for good is out where none was registered in its place. -/
theorem stopped_is_out {h : History} {d : Nat} {k : Kind × Nat}
    (stop : h.state.stop d = some k) (alone : h.heirs d = []) : ¬In h d := by
  intro is
  cases is with
  | self _ none_ => simp [stop] at none_
  | heir _ mem _ => simp [alone] at mem

/-! ## The computer, the relay and the messages between them -/

/-- What the computer sends the relay of one key. -/
inductive Said
  | agree | withdraw
  deriving DecidableEq, Repr

/-- One key, as the computer and the relay have it. -/
structure World where
  history : History
  /-- The devices that gave the key. The computer's file has them. -/
  givers : List Nat
  /-- Whether the last list that the relay sent on this connection has the key. -/
  listed : Bool
  /-- Whether a list came on this connection. -/
  heard : Bool
  /-- Whether the computer agreed to the key on this connection, with no withdrawal
  since and no list since that has the key. -/
  agreed : Bool
  /-- The messages on their way to the relay, the first one first. -/
  toRelay : List Said
  /-- Whether the relay has a valid vouch by the key. -/
  vouch : Bool

/-- A device that gave the key is in. -/
def World.isIn (w : World) : Prop := ∃ d ∈ w.givers, In w.history d

inductive Act
  /-- The applied history becomes `h`, by a slot, a reload or a load. -/
  | history (h : History)
  /-- Device `d`, which is in, gives the key. -/
  | give (d : Nat)
  /-- The file drops device `d`, which is out. -/
  | forget (d : Nat)
  /-- The file is damaged, and the computer starts a new one. -/
  | damage
  /-- The relay's list arrives. -/
  | list
  /-- The relay asked, and the computer agrees. -/
  | agree
  | withdraw
  /-- The relay acts on the next message. -/
  | take
  /-- The vouch ends by its date. -/
  | expire
  /-- The connection is lost, as the computer's program ends too, and with it what
  is on its way. -/
  | lose

def enabled (w : World) : Act → Prop
  | .give d => In w.history d
  | .agree => w.isIn
  | .forget d => ¬In w.history d
  | .withdraw => w.listed = true ∧ ¬w.isIn
  | .take => w.toRelay ≠ []
  | .history _ | .damage | .list | .expire | .lose => True

/-- What the relay has of the key once it acted on `messages`. An agreement answers
a question that the phone still waits for. -/
def acted (vouch : Bool) : List Said → Bool
  | [] => vouch
  | .agree :: rest => acted true rest
  | .withdraw :: rest => acted false rest

def act (w : World) : Act → World
  | .history h => { w with history := h }
  | .give d => { w with givers := d :: w.givers }
  | .forget d => { w with givers := w.givers.filter (· ≠ d) }
  | .damage => { w with givers := [] }
  | .list =>
      { w with
        listed := w.vouch
        heard := true
        agreed := w.agreed && !(w.vouch && !w.toRelay.contains .withdraw) }
  | .agree => { w with agreed := true, toRelay := w.toRelay ++ [.agree] }
  | .withdraw =>
      { w with listed := false, agreed := false, toRelay := w.toRelay ++ [.withdraw] }
  | .take => { w with toRelay := w.toRelay.drop 1, vouch := acted w.vouch (w.toRelay.take 1) }
  | .expire => { w with vouch := false }
  | .lose => { w with listed := false, heard := false, agreed := false, toRelay := [] }

/-- **The computer agrees for a device that the applied history has in.** -/
theorem agrees_for_a_device_in {w : World} (e : enabled w .agree) :
    ∃ d ∈ w.givers, In w.history d := e

/-- **A key with a device in keeps the computer's agreement.** -/
theorem withdraws_for_none_in {w : World} (e : enabled w .withdraw) :
    ∀ d ∈ w.givers, ¬In w.history d :=
  fun d mem is => e.2 ⟨d, mem, is⟩

/-- **A phone that is in keeps its vouch over a damaged file,** once it gave its key
again before the withdrawal goes out. -/
theorem given_again_keeps {w : World} {d : Nat} (is : In w.history d) :
    ¬enabled (act (act w .damage) (.give d)) .withdraw :=
  fun e => e.2 ⟨d, List.mem_cons_self, is⟩

/-- Dropping a device that is out changes nothing for the key. -/
theorem forget_keeps_in {w : World} {d : Nat} (out : enabled w (.forget d)) :
    (act w (.forget d)).isIn ↔ w.isIn := by
  constructor
  · rintro ⟨x, mem, is⟩
    exact ⟨x, (List.mem_filter.mp mem).1, is⟩
  · rintro ⟨x, mem, is⟩
    refine ⟨x, List.mem_filter.mpr ⟨mem, ?_⟩, is⟩
    simp only [decide_eq_true_eq]
    rintro rfl
    exact out is

/-- The relay acts on `n` messages. -/
def taken (w : World) : Nat → World
  | 0 => w
  | n + 1 => taken (act w .take) n

theorem acted_cons (v : Bool) (m : Said) (rest : List Said) :
    acted v (m :: rest) = acted (acted v [m]) rest := by
  cases m <;> rfl

/-- The relay acts on the messages in their order. -/
theorem taken_all (w : World) : (taken w w.toRelay.length).vouch = acted w.vouch w.toRelay := by
  generalize h : w.toRelay = q
  induction q generalizing w with
  | nil => simp [taken, acted]
  | cons m rest ih =>
    have next : (act w .take).toRelay = rest := by simp [act, h]
    simp only [List.length_cons, taken]
    rw [ih _ next, acted_cons]
    simp [act, h]

theorem acted_last (v : Bool) (q : List Said) (m : Said) :
    acted v (q ++ [m]) = acted v [m] := by
  induction q generalizing v with
  | nil => rfl
  | cons x rest ih => cases x <;> cases m <;> simp [acted, ih]

/-- **From each state, the relay's next list ends the vouch of a key with no device
in,** whatever was on its way to the relay before. -/
theorem next_list_withdraws {w : World} (out : ¬w.isIn) (has : w.vouch = true) :
    let heard := act w .list
    enabled heard .withdraw ∧
      let said := act heard .withdraw
      (taken said said.toRelay.length).vouch = false := by
  refine ⟨⟨has, out⟩, ?_⟩
  simp only [taken_all]
  simp [act, acted_last, acted]

/-- **The computer's last agreement stands.** A withdrawal before it, on its way or
not, ends nothing of it. -/
theorem last_agreement_stands (w : World) :
    let said := act w .agree
    (taken said said.toRelay.length).vouch = true := by
  simp only [taken_all]
  simp [act, acted_last, acted]

/-! ## What a phone that gives its key hears -/

/-- What the computer answers a phone that gives its key: whether the relay lists the
phone, or none where the computer can't tell. -/
def World.answer (w : World) : Option Bool :=
  if !w.heard then none
  else if w.listed then some true
  else if w.agreed then none
  else some false

/-- A vouch doesn't reach its end between a list that has it and the relay's receipt of
an agreement to another one. Where it does, the phone asks once more. -/
def Timely (w : World) : Act → Prop
  | .expire => .agree ∈ w.toRelay → w.agreed = true
  | _ => True

/-- What the computer can reach from a connection on which nothing was said. -/
inductive Reached : World → Prop
  | start (w : World) : Reached (act w .lose)
  | step {w : World} (a : Act) : Reached w → enabled w a → Timely w a → Reached (act w a)

theorem agreement_on_its_way {q : List Said} (agreed : acted false q = true) : .agree ∈ q := by
  induction q with
  | nil => simp [acted] at agreed
  | cons m rest ih => cases m <;> simp_all [acted]

/-- An agreement on its way stands whatever the relay had before. -/
theorem agreement_stands {q : List Said} (agreed : acted false q = true) :
    acted true q = true := by
  cases q with
  | nil => rfl
  | cons m rest => cases m <;> simpa [acted] using agreed

/-- The computer knows of each agreement on its way to the relay, and of each vouch that
stands once the relay acted on what is on its way. -/
structure World.Knows (w : World) : Prop where
  onItsWay : acted false w.toRelay = true →
    w.agreed = true ∨ w.vouch = true ∧ .withdraw ∉ w.toRelay
  stands : w.heard = true → acted w.vouch w.toRelay = true → w.listed = true ∨ w.agreed = true

theorem reached_knows {w : World} (r : Reached w) : w.Knows := by
  induction r with
  | start w => exact ⟨by simp [act, acted], by simp [act]⟩
  | @step w a _ _ timely ih =>
    obtain ⟨way, stands⟩ := ih
    cases a with
    | history | give | forget | damage => exact ⟨way, stands⟩
    | lose => exact ⟨by simp [act, acted], by simp [act]⟩
    | agree => exact ⟨fun _ => .inl rfl, fun _ _ => .inr rfl⟩
    | withdraw => constructor <;> simp [act, acted_last, acted]
    | list =>
      constructor
      · intro last
        cases v : w.vouch <;> by_cases has : Said.withdraw ∈ w.toRelay <;>
          simp_all [act]
      · intro _ last
        cases v : w.vouch <;> simp_all [act]
    | expire =>
      have known : acted false w.toRelay = true → w.agreed = true :=
        fun last => timely (agreement_on_its_way last)
      exact ⟨fun last => .inl (known last), fun _ last => .inr (known last)⟩
    | take =>
      cases q : w.toRelay with
      | nil => constructor <;> simp_all [act, acted]
      | cons m rest =>
        simp only [q] at way stands
        cases m with
        | withdraw => constructor <;> simp_all [act, acted]
        | agree =>
          refine ⟨fun last => ?_, by simpa [act, acted, q] using stands⟩
          have last : acted false rest = true := by simpa [act, q] using last
          rcases way (agreement_stands last) with agreed | ⟨_, none_⟩
          · exact .inl agreed
          · exact .inr ⟨by simp [act, acted, q], by simp_all [act]⟩

/-- **The computer tells no phone that its vouch is over while the vouch stands,** or
while the agreement to it is on its way. The phone would drop the vouch and ask for
another one. -/
theorem standing_vouch_not_denied {w : World} (r : Reached w)
    (stands : (taken w w.toRelay.length).vouch = true) : w.answer ≠ some false := by
  rw [taken_all] at stands
  have knows := (reached_knows r).stands
  unfold World.answer
  cases h : w.heard <;> cases l : w.listed <;> cases g : w.agreed <;> simp_all

/-- **A phone whose vouch ended hears so** once a list that has the vouch came, and then
one without it. -/
theorem ended_vouch_denied {w : World} (has : w.vouch = true)
    (none_ : .withdraw ∉ w.toRelay) :
    (act (act (act w .list) .expire) .list).answer = some false := by
  simp [World.answer, act, has, none_]

end CovenSequence.RelayAgreement
