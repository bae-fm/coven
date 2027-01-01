import CovenIO.WaitingNetwork

/-! # The wait of a device's relay dialer (§20.2)

A device reaches the computer that keeps its store at the computer's own
addresses, and through a relay when none of these answers. The relay's dialer
has a wait of its own, which says when it may dial again (`Dialer`).

* `direct_never_held`: whatever the relay answered, a try dials each direct
  address that the device knows.
* `mark_down_dials_no_relay`: while the computer's list says that the relay is
  off, no try dials it.
* `event_ends_wait`, `event_keeps_count`: a network report, a found computer,
  the person's need and the person's retry end the wait after an end that is no
  answer, *not here* among them, and the wait after too many connections. The
  next wait goes on from the same count.
* `event_keeps_limit`, `event_keeps_fault`: none of them ends the day's limit,
  or the hour after a fault of coven's own.
* `past_limit_waits`: a limit whose time is over counts as no answer.
* `not_reached_ends_early`: a try that the relay ended counts as one that the
  computer didn't answer. Each of the events ends the wait of the pass that it
  failed.
* `dial_rate`: in `t` seconds without an event, the dialer dials an unanswering
  relay at most `1 + t / 60` times once its wait has grown to a minute.
-/
namespace CovenIO.Relay

/-- How a relay's connection ended, as the device's dialer hears it. -/
inductive End
  /-- No answer: no code, time up, the computer connected again, a failure of
  the relay, a relay that can't be reached or proved, or *not here*. -/
  | unanswered
  /-- Too many connections of this address, or of this computer. -/
  | crowded
  /-- The day's bytes are used up until this time. -/
  | limit (until_ : Nat)
  /-- The relay says that this device broke the protocol. -/
  | fault
  deriving DecidableEq, Repr

/-- What the dialer waits for. -/
structure Wait where
  until_ : Nat
  /-- Whether an event ends it. -/
  ends : Bool
  deriving DecidableEq, Repr

structure Dialer where
  now : Nat
  /-- The unanswered ends since the relay last led to the computer. -/
  failures : Nat
  wait : Option Wait
  deriving DecidableEq, Repr

/-- The longest wait after an unanswered end. -/
def minute : Nat := 60

/-- A second, doubled with each unanswered end, up to a minute. -/
def grown (failures : Nat) : Nat := min (2 ^ failures) minute

/-- The connection ended, or none opened. -/
def Dialer.ended (d : Dialer) : End → Dialer
  | .unanswered => { d with failures := d.failures + 1, wait := some ⟨d.now + grown d.failures, true⟩ }
  | .crowded => { d with wait := some ⟨d.now + minute, true⟩ }
  | .limit t =>
      -- A limit whose time is over says no more than no answer does.
      if d.now < t then { d with wait := some ⟨t, false⟩ }
      else { d with failures := d.failures + 1, wait := some ⟨d.now + grown d.failures, true⟩ }
  | .fault => { d with wait := some ⟨d.now + 3600, false⟩ }

/-- The computer proved its key through the relay. -/
def Dialer.reached (d : Dialer) : Dialer := { d with failures := 0, wait := none }

/-- A network report, a found computer, the person's need or their retry. -/
def Dialer.event (d : Dialer) : Dialer :=
  match d.wait with
  | some w => if w.ends then { d with wait := none } else d
  | none => d

def Dialer.may (d : Dialer) : Bool :=
  match d.wait with
  | some w => decide (w.until_ ≤ d.now)
  | none => true

/-- What a try dials: a direct address by its number, or the relay. -/
inductive Path
  | direct (address : Nat)
  | relay
  deriving DecidableEq, Repr

/-- The paths that one try dials, where `mark` says that the computer's list has
the relay on. -/
def tries (addresses : List Nat) (mark : Bool) (d : Dialer) : List Path :=
  addresses.map .direct ++ if mark && d.may then [.relay] else []

/-- **The relay never holds a direct try,** whatever it answered before. -/
theorem direct_never_held (addresses : List Nat) (mark : Bool) (d : Dialer) {a : Nat}
    (known : a ∈ addresses) : .direct a ∈ tries addresses mark d := by
  simp [tries, known]

theorem mark_down_dials_no_relay (addresses : List Nat) (d : Dialer) :
    .relay ∉ tries addresses false d := by
  simp [tries]

/-- With the relay waiting, a try is the direct addresses. -/
theorem waiting_dials_direct (addresses : List Nat) (mark : Bool) (d : Dialer)
    (waits : d.may = false) : tries addresses mark d = addresses.map .direct := by
  simp [tries, waits]

theorem event_ends_wait (d : Dialer) {e : End} (ends : e = .unanswered ∨ e = .crowded) :
    (d.ended e).event.may = true := by
  rcases ends with rfl | rfl <;> simp [Dialer.ended, Dialer.event, Dialer.may]

theorem event_keeps_count (d : Dialer) : d.event.failures = d.failures := by
  unfold Dialer.event
  split
  · split <;> rfl
  · rfl

theorem event_keeps_limit (d : Dialer) (t : Nat) (ahead : d.now < t) :
    (d.ended (.limit t)).event = d.ended (.limit t) := by
  simp [Dialer.ended, Dialer.event, ahead]

theorem event_keeps_fault (d : Dialer) : (d.ended .fault).event = d.ended .fault := by
  simp [Dialer.ended, Dialer.event]

/-- A limit holds the relay until its time, and no longer. -/
theorem limit_ends_at_its_time (d : Dialer) (t later : Nat) (ahead : d.now < t) :
    ({ d.ended (.limit t) with now := later } : Dialer).may = decide (t ≤ later) := by
  simp [Dialer.ended, Dialer.may, ahead]

/-- A relay that tells a limit whose time is over is not dialed again at once. -/
theorem past_limit_waits (d : Dialer) (t : Nat) (over : t ≤ d.now) :
    d.ended (.limit t) = d.ended .unanswered := by
  simp [Dialer.ended, Nat.not_lt.mpr over]

/-! ## The pass that the relay failed -/

open CovenIO.Waiting

/-- What the wait of the failed pass names. Each end of the relay leaves the
computer unreached, as silent addresses do, a limit too: the network can change
to one on which a direct address answers. -/
def prereq : End → Nat := fun _ => network

/-- **Each event ends the wait of a pass that the relay failed.** -/
theorem not_reached_ends_early (e : End) (r : Reached) (s : Session) (a : Armed)
    (armed : s.armed = some a) (idle : s.running = none) (names : a.prereq = prereq e) :
    (run s (heard false r)).map (·.ready) = some true :=
  reached_ends_wait r s a armed idle names

/-! ## How often an unanswering relay is dialed -/

theorem grown_positive (f : Nat) : 0 < grown f := by
  have : 0 < 2 ^ f := Nat.two_pow_pos f
  simp [grown, minute]; omega

theorem grown_cap (f : Nat) : grown f ≤ minute := Nat.min_le_right _ _

theorem grown_full {f : Nat} (many : 6 ≤ f) : grown f = minute := by
  have : 2 ^ 6 ≤ 2 ^ f := Nat.pow_le_pow_right (by decide) many
  simp [grown, minute]; omega

/-- When each dial of a run began: every next one waits out the wait of the one
before. -/
inductive Dials : Nat → List Nat → Prop
  | none (f : Nat) : Dials f []
  | one (f t : Nat) : Dials f [t]
  | next {f t u : Nat} {rest : List Nat} (waited : t + grown f ≤ u)
      (more : Dials (f + 1) (u :: rest)) : Dials f (t :: u :: rest)

theorem dials_span {f t : Nat} {rest : List Nat} (many : 6 ≤ f) (d : Dials f (t :: rest)) :
    ∀ u ∈ (t :: rest).getLast?, t + minute * rest.length ≤ u := by
  induction rest generalizing f t with
  | nil => intro u h; simp at h; simp [h]
  | cons v rest ih =>
    cases d with
    | next waited more =>
      intro u h
      have last : u ∈ (v :: rest).getLast? := by simpa [List.getLast?_cons_cons] using h
      have := ih (by omega) more u last
      rw [grown_full many] at waited
      simp only [List.length_cons, Nat.mul_succ]
      omega

/-- **An unanswering relay is dialed once a minute** after six failures: dials
that fit in `t` seconds are at most `1 + t / 60`. -/
theorem dial_rate {f t first last : Nat} {rest : List Nat} (many : 6 ≤ f)
    (d : Dials f (first :: rest)) (ends : (first :: rest).getLast? = some last)
    (span : last ≤ first + t) : rest.length ≤ t / minute := by
  have := dials_span many d last (by simp [ends])
  rw [Nat.le_div_iff_mul_le (by decide : 0 < minute), Nat.mul_comm]
  omega

namespace Examples

/-- Ben's phone hears *not here* three times and waits four seconds. His phone
joins another network, and the relay is dialed again at once. -/
theorem a_new_network_ends_the_wait :
    let d : Dialer := ⟨0, 0, none⟩
    let waiting := ((d.ended .unanswered).ended .unanswered).ended .unanswered
    waiting.wait = some ⟨4, true⟩ ∧ waiting.may = false ∧ waiting.event.may = true := by
  decide

/-- The day's bytes are used up. Ben's retry dials his computer's addresses, and
the relay waits until the next day. -/
theorem a_retry_keeps_the_limit :
    tries [1, 2] true ((⟨100, 0, none⟩ : Dialer).ended (.limit 900)).event =
      [.direct 1, .direct 2] := by
  decide

end Examples

end CovenIO.Relay
