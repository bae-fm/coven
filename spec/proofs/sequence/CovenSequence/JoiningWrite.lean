/-!
# A member's devices write their profile as their registration applies

The new person's name and the circle their admission made are facts of the
admission (§13.2). The store's creator has the same facts: slot 1 records her
name and her private circle as it registers her first device (§10.3). The app
registers a joining write, which runs in the transaction that first applies a
device's registration and reads the store as that transaction leaves it: the
profile is committed with the registration, and queued like any local write
(§13.1, §13.2, §19.3). A device whose app is newer than the store registers
while audiences of it wait for their rebuild, which refuse writes: the joining
write stays owed, and runs in the commit after which no audience of the device
waits, one that started to wait since the registration included (§13.2). This
module follows one member's devices, a joiner's or the creator's, through the
admission or the creation, a restore or pairing's new device, a lost first
device, the waits that start and end, and a landed write. coven can't know
which audiences the app's function writes, so the model lets it write each
one that waits, and the circle that the facts name. That circle may be deleted,
or left by the member, which no other member of it can undo here.

`World.facts` says whether the member's state in history holds the facts, and
the rules say which step puts them there. `Rules.admissionRecords`: the
admission records the joiner's facts; without it they are kept only on the
joining phone, as a device record until the app acts on it, and go with the
phone. `Rules.creationRecords`: slot 1 records the creator's facts; without
it her profile is only her first write's row, queued on the creating laptop,
and goes with the laptop.

- `every_device_has_profile`: with the rules, and while the member reads the
  circle the facts name, every device of the member whose registration applied,
  and no audience of which waits, has the profile, the creator's as a
  joiner's, whichever devices were lost, whether or not the first write landed.
  A device whose history already holds the row finds it and writes nothing.
- `ending_a_wait_commits`: with the rules, the commit that ends a wait is never
  refused.
- `refused_while_waiting`: with the write at the registration instead, the
  waiting audiences refuse it, the registration rolls back with it, and the
  device never registers.
- `refused_after_a_later_wait`: with the write run once the waits of its
  registration have ended, an audience that started to wait since refuses it,
  and the commit that ends the last of those waits rolls back.
- `refused_after_deletion`: with the owed write run though the member no longer
  reads the circle the facts name, that circle refuses it, and the commit that
  ends the last wait rolls back.
- `device_record_lost`: with the joiner's facts on the joining phone only, the
  phone is lost before its write lands, and a device of the member restored
  from their code registers with the member and no profile, in every
  extension.
- `creator_profile_lost`: with the creator's facts absent from slot 1, the
  creating laptop is lost before its first write lands, and a device of hers
  restored from her code registers with her and no profile, in every
  extension.
-/
namespace CovenSequence.JoiningWrite

structure World where
  /-- The member's admission, or the creation that made her, applied. -/
  admitted : Bool
  /-- The member's state in history holds the join's facts. -/
  facts : Bool
  /-- The joining phone still holds its record of the join's facts. -/
  phone : Bool
  /-- A profile write is queued on some device, not yet landed. -/
  owed : Bool
  /-- The profile row is in history. -/
  landed : Bool
  /-- The devices of the member whose registration applied. -/
  devices : List Nat
  /-- The devices whose joining write is owed. -/
  waiting : List Nat
  /-- The audiences that wait for their rebuild, each with its device. -/
  waits : List (Nat × Nat)
  /-- The audiences that waited as their device registered. -/
  atRegistration : List (Nat × Nat)
  /-- The devices whose store holds the profile. -/
  has : List Nat
  /-- The member no longer reads the circle the facts name. -/
  gone : Bool
  deriving DecidableEq, Repr

def start : World := ⟨false, false, false, false, false, [], [], [], [], [], false⟩

structure Rules where
  /-- An admission records the joiner's facts in the member's state. -/
  admissionRecords : Bool
  /-- Slot 1 records the creator's facts in her state. -/
  creationRecords : Bool
  /-- The joining write of a registration with audiences that wait stays
  owed. -/
  staysOwed : Bool
  /-- An owed joining write runs only once no audience of its device waits,
  and not once those that waited at the registration have their rows. -/
  untilNoneWaits : Bool
  /-- The joining write runs only while the member reads the circle the facts
  name. -/
  whileRead : Bool
  deriving DecidableEq, Repr

def Rules.correct : Rules := ⟨true, true, true, true, true⟩

inductive Act where
  /-- The admission applies on the joining phone, device 0, with the audiences
  `below` below its app's version. -/
  | admission (below : List Nat)
  /-- Slot 1 applies on the creating laptop, device 0, making the member the
  store's creator. -/
  | create
  /-- Where the facts are on the phone only, its app writes the profile. -/
  | phoneWrites
  /-- A queued profile write lands in history. -/
  | land
  /-- Device 0 is lost: its queue and its record go with it. -/
  | lose
  /-- Another device of the member registers (a restore, a pairing, a reset),
  with the audiences `below` below its app's version. -/
  | register (device : Nat) (below : List Nat)
  /-- An audience starts to wait on a registered device. -/
  | starts (device audience : Nat)
  /-- A wait ends: a rebuild installs, a raise loads, or the device stops
  reading the circle. -/
  | ends (device audience : Nat)
  /-- The circle the facts name is deleted, or the member leaves it. -/
  | goes
  deriving DecidableEq, Repr

def enabled (w : World) : Act → Bool
  | .admission _ => !w.admitted
  | .create => !w.admitted
  | .phoneWrites => !w.facts && w.phone && w.devices.contains 0 && !w.has.contains 0
  | .land => w.owed
  | .lose => w.devices.contains 0
  | .register d _ => w.admitted && d != 0 && !w.devices.contains d
  | .starts d _ => w.devices.contains d
  | .ends d a => w.waits.contains (d, a)
  | .goes => w.admitted && !w.gone

/-- Whether the commit that leaves `left` waiting runs the owed joining write of
`device`. -/
def due (R : Rules) (w : World) (device : Nat) (left : List (Nat × Nat)) : Bool :=
  w.waiting.contains device && !(R.whileRead && w.gone) &&
    if R.untilNoneWaits then !left.any (·.1 == device)
    else !left.any fun wait => wait.1 == device && w.atRegistration.contains wait

/-- `device` registers with the audiences `below` below its app's version, and
its member's facts in her state: the joining write runs with the registration,
or with audiences that wait stays owed. A waiting audience would refuse it, and
the commit would roll back. -/
def registered (R : Rules) (w : World) (device : Nat) (below : List Nat) : World :=
  if below.isEmpty then
    if w.gone then
      -- The write into the gone circle would be refused.
      if R.whileRead then { w with devices := device :: w.devices } else w
    else
    -- The joining write reads the store as the registration leaves it: a row in
    -- history is found, and none is written then.
    { w with devices := device :: w.devices, has := device :: w.has,
             owed := w.owed || !w.landed }
  else if R.staysOwed then
    { w with devices := device :: w.devices, waiting := device :: w.waiting,
             waits := below.map (device, ·) ++ w.waits,
             atRegistration := below.map (device, ·) ++ w.atRegistration }
  else w

def act (R : Rules) (w : World) : Act → World
  | .admission below =>
    if !R.admissionRecords then { w with admitted := true, phone := true, devices := [0] }
    else
      let next := registered R { w with devices := [] } 0 below
      if next.devices.contains 0 then
        { next with admitted := true, facts := true, phone := true }
      else w
  | .create =>
    -- The laptop queues the profile either way: the joining write as slot 1
    -- applies, or without the facts, the app's first write.
    { w with admitted := true, facts := R.creationRecords, owed := true, devices := [0],
             has := [0] }
  | .phoneWrites => { w with phone := false, owed := true, has := 0 :: w.has }
  | .land => { w with owed := false, landed := true }
  | .lose =>
    { w with phone := false, owed := false, devices := w.devices.filter (· != 0),
             has := w.has.filter (· != 0), waiting := w.waiting.filter (· != 0),
             waits := w.waits.filter (·.1 != 0) }
  | .register d below =>
    if !w.facts then
      { w with devices := d :: w.devices, has := if w.landed then d :: w.has else w.has }
    else registered R w d below
  | .starts d a => { w with waits := (d, a) :: w.waits }
  | .ends d a =>
    let left := w.waits.filter (· != (d, a))
    if due R w d left then
      -- A waiting audience refuses the write, as a gone circle does, and the
      -- commit rolls back.
      if left.any (·.1 == d) || w.gone then w
      else
        { w with waits := left, waiting := w.waiting.filter (· != d), has := d :: w.has,
                 owed := w.owed || !w.landed }
    else { w with waits := left }
  | .goes => { w with gone := true }

/-- Take each act in turn while it is enabled. -/
def trace (R : Rules) : World → List Act → Option World
  | w, [] => some w
  | w, a :: rest => if enabled w a then trace R (act R w a) rest else none

/-- While the member reads the circle the facts name, every device whose
registration applied has the profile or its joining write owed, and one that
owes it has an audience that waits; a member admitted or created has the facts
in her state. -/
structure Inv (w : World) : Prop where
  profile : w.gone = false → ∀ d ∈ w.devices, d ∈ w.has ∨ d ∈ w.waiting
  owes : w.gone = false → ∀ d ∈ w.waiting, ∃ a, (d, a) ∈ w.waits
  facts : w.admitted = true → w.facts = true

theorem inv_start : Inv start :=
  ⟨fun _ => by simp [start], fun _ => by simp [start], by simp [start]⟩

/-- A registration keeps each device's profile or debt, and a debt's wait. -/
theorem registered_keeps (w : World) (device : Nat) (below : List Nat)
    (read : w.gone = false)
    (profile : ∀ d ∈ w.devices, d ∈ w.has ∨ d ∈ w.waiting)
    (owes : ∀ d ∈ w.waiting, ∃ a, (d, a) ∈ w.waits) :
    (∀ d ∈ (registered Rules.correct w device below).devices,
        d ∈ (registered Rules.correct w device below).has ∨
          d ∈ (registered Rules.correct w device below).waiting) ∧
      (∀ d ∈ (registered Rules.correct w device below).waiting,
        ∃ a, (d, a) ∈ (registered Rules.correct w device below).waits) ∧
      device ∈ (registered Rules.correct w device below).devices := by
  cases below with
  | nil =>
    simp only [registered, List.isEmpty_nil, ite_true, read, Bool.false_eq_true, ite_false]
    refine ⟨?_, owes, by simp⟩
    intro d hd
    rcases List.mem_cons.mp hd with rfl | hd
    · exact Or.inl List.mem_cons_self
    · exact (profile d hd).imp (List.mem_cons_of_mem _) id
  | cons first rest =>
    simp only [registered, List.isEmpty_cons, Rules.correct, Bool.false_eq_true, ite_false,
      ite_true]
    refine ⟨?_, ?_, by simp⟩
    · intro d hd
      rcases List.mem_cons.mp hd with rfl | hd
      · exact Or.inr List.mem_cons_self
      · exact (profile d hd).imp id (List.mem_cons_of_mem _)
    · intro d hd
      rcases List.mem_cons.mp hd with rfl | hd
      · exact ⟨first, by simp⟩
      · obtain ⟨a, ha⟩ := owes d hd
        exact ⟨a, List.mem_append_right _ ha⟩

/-- A registration leaves what the member reads and her facts as they were. -/
theorem registered_same (R : Rules) (w : World) (device : Nat) (below : List Nat) :
    (registered R w device below).admitted = w.admitted ∧
      (registered R w device below).facts = w.facts ∧
      (registered R w device below).gone = w.gone := by
  unfold registered
  repeat' split
  all_goals exact ⟨rfl, rfl, rfl⟩

/-- With the circle the facts name gone, a registration still applies. -/
theorem registers_when_gone (w : World) (device : Nat) (below : List Nat) :
    device ∈ (registered Rules.correct w device below).devices := by
  unfold registered
  simp only [Rules.correct, ite_true]
  repeat' split
  all_goals simp

theorem inv_step (w : World) (a : Act) (inv : Inv w)
    (e : enabled w a = true) : Inv (act Rules.correct w a) := by
  obtain ⟨profile, owes, facts⟩ := inv
  cases a with
  | admission below =>
    have there : (registered Rules.correct { w with devices := [] } 0 below).devices.contains 0 =
        true := by
      simpa using registers_when_gone { w with devices := [] } 0 below
    have records : Rules.correct.admissionRecords = true := rfl
    have same := registered_same Rules.correct { w with devices := [] } 0 below
    simp only [act, records, Bool.not_true, Bool.false_eq_true, ite_false, there, ite_true]
    refine ⟨fun read => ?_, fun read => ?_, by simp⟩
    all_goals
      have was : w.gone = false := same.2.2.symm.trans read
      have keeps := registered_keeps { w with devices := [] } 0 below was (by simp) (owes was)
    · exact keeps.1
    · exact keeps.2.1
  | create =>
    exact ⟨fun _ => by simp [act], fun read => by simpa [act] using owes (by simpa [act] using read),
      by simp [act, Rules.correct]⟩
  | phoneWrites =>
    refine ⟨fun read => ?_, fun read => by simpa [act] using owes (by simpa [act] using read),
      by simpa [act] using facts⟩
    intro d hd
    exact (profile (by simpa [act] using read) d (by simpa [act] using hd)).imp
      (fun h => List.mem_cons_of_mem _ h) (fun h => by simpa [act] using h)
  | land =>
    exact ⟨fun read => by simpa [act] using profile (by simpa [act] using read),
      fun read => by simpa [act] using owes (by simpa [act] using read),
      by simpa [act] using facts⟩
  | lose =>
    refine ⟨fun read => ?_, fun read => ?_, by simpa [act] using facts⟩
    · intro d hd
      simp only [act, List.mem_filter] at hd ⊢
      exact (profile (by simpa [act] using read) d hd.1).imp (fun h => ⟨h, hd.2⟩) (fun h => ⟨h, hd.2⟩)
    · intro d hd
      simp only [act, List.mem_filter] at hd ⊢
      obtain ⟨audience, waits⟩ := owes (by simpa [act] using read) d hd.1
      exact ⟨audience, waits, hd.2⟩
  | register device below =>
    have admitted : w.admitted = true := by
      simp only [enabled, Bool.and_eq_true] at e
      exact e.1.1
    have held := facts admitted
    have same := registered_same Rules.correct w device below
    simp only [act, held, Bool.not_true, Bool.false_eq_true, ite_false]
    refine ⟨fun read => ?_, fun read => ?_, fun _ => same.2.1.trans held⟩
    all_goals
      have was : w.gone = false := same.2.2.symm.trans read
      have keeps := registered_keeps w device below was (profile was) (owes was)
    · exact keeps.1
    · exact keeps.2.1
  | starts device audience =>
    refine ⟨fun read => by simpa [act] using profile (by simpa [act] using read),
      fun read => ?_, by simpa [act] using facts⟩
    intro d hd
    obtain ⟨a, ha⟩ := owes (by simpa [act] using read) d (by simpa [act] using hd)
    exact ⟨a, List.mem_cons_of_mem _ ha⟩
  | goes =>
    exact ⟨fun read => by simp [act] at read, fun read => by simp [act] at read,
      by simpa [act] using facts⟩
  | ends device audience =>
    have stays : (act Rules.correct w (.ends device audience)).gone = w.gone := by
      simp only [act]
      repeat' split
      all_goals rfl
    have keptFacts : (act Rules.correct w (.ends device audience)).admitted = true →
        (act Rules.correct w (.ends device audience)).facts = true := by
      simp only [act]
      repeat' split
      all_goals exact facts
    suffices h : w.gone = false →
        (∀ d ∈ (act Rules.correct w (.ends device audience)).devices,
          d ∈ (act Rules.correct w (.ends device audience)).has ∨
            d ∈ (act Rules.correct w (.ends device audience)).waiting) ∧
        (∀ d ∈ (act Rules.correct w (.ends device audience)).waiting,
          ∃ a, (d, a) ∈ (act Rules.correct w (.ends device audience)).waits) from
      ⟨fun read => (h (stays.symm.trans read)).1, fun read => (h (stays.symm.trans read)).2,
        keptFacts⟩
    intro read
    have other : ∀ d ∈ w.waiting, d ≠ device →
        ∃ a, (d, a) ∈ w.waits.filter (· != (device, audience)) := by
      intro d hd different
      obtain ⟨a, ha⟩ := owes read d hd
      exact ⟨a, List.mem_filter.mpr ⟨ha, by simp [different]⟩⟩
    have untilNone : Rules.correct.untilNoneWaits = true := rfl
    have whileRead : Rules.correct.whileRead = true := rfl
    cases still : (w.waits.filter (· != (device, audience))).any (·.1 == device) with
    | true =>
      -- Another audience of the device waits: the write isn't due.
      have notDue : due Rules.correct w device
          (w.waits.filter (· != (device, audience))) = false := by
        simp only [due, untilNone, ite_true, still, Bool.not_true, Bool.and_false]
      simp only [act, notDue, Bool.false_eq_true, ite_false]
      refine ⟨profile read, ?_⟩
      intro d hd
      by_cases same : d = device
      · obtain ⟨wait, member, of⟩ := List.any_eq_true.mp still
        have owner : wait.1 = d := by rw [same]; exact beq_iff_eq.mp of
        exact ⟨wait.2, by rw [← owner]; exact member⟩
      · exact other d hd same
    | false =>
      cases owed : w.waiting.contains device with
      | true =>
        have isDue : due Rules.correct w device
            (w.waits.filter (· != (device, audience))) = true := by
          simp only [due, owed, whileRead, read, untilNone, ite_true, still, Bool.and_false,
            Bool.not_false, Bool.and_true]
        simp only [act, isDue, ite_true, still, read, Bool.or_self, Bool.false_eq_true, ite_false]
        refine ⟨?_, ?_⟩
        · intro d hd
          by_cases same : d = device
          · exact Or.inl (same ▸ List.mem_cons_self)
          · exact (profile read d hd).imp (List.mem_cons_of_mem _)
              (fun h => List.mem_filter.mpr ⟨h, by simpa using same⟩)
        · intro d hd
          have keeps := List.mem_filter.mp hd
          exact other d keeps.1 (by simpa using keeps.2)
      | false =>
        have notDue : due Rules.correct w device
            (w.waits.filter (· != (device, audience))) = false := by
          simp only [due, owed, Bool.false_and]
        simp only [act, notDue, Bool.false_eq_true, ite_false]
        refine ⟨profile read, ?_⟩
        intro d hd
        refine other d hd ?_
        rintro rfl
        have : w.waiting.contains d = true := by simpa using hd
        rw [owed] at this
        cases this

theorem trace_inv : ∀ (rest : List Act) (w w' : World), Inv w →
    trace Rules.correct w rest = some w' → Inv w'
  | [], w, w', inv, h => by simp [trace] at h; subst h; exact inv
  | a :: rest, w, w', inv, h => by
    simp only [trace] at h
    split at h
    · rename_i e
      exact trace_inv rest _ _ (inv_step w a inv e) h
    · cases h

/-- **Every device of the member has the profile.** With the facts in the
member's state, recorded by her admission or by slot 1, and while she reads the
circle they name, each device whose registration applied, and no audience of
which waits, has the profile in its store, in every history of joins,
creations, restores, new devices, lost first devices, waits and landed
writes. -/
theorem every_device_has_profile (rest : List Act) (w : World)
    (h : trace Rules.correct start rest = some w) (read : w.gone = false) :
    ∀ d ∈ w.devices, (∀ a, (d, a) ∉ w.waits) → d ∈ w.has := by
  intro d registered done
  have inv := trace_inv rest start w inv_start h
  refine (inv.profile read d registered).resolve_right fun owed => ?_
  obtain ⟨a, waits⟩ := inv.owes read d owed
  exact done a waits

/-- **The commit that ends a wait is never refused:** the wait is over in the
world it leaves. -/
theorem ending_a_wait_commits (w : World) (device audience : Nat) :
    (device, audience) ∉ (act Rules.correct w (.ends device audience)).waits := by
  have untilNone : Rules.correct.untilNoneWaits = true := rfl
  have over : (device, audience) ∉ w.waits.filter (· != (device, audience)) := by simp
  cases still : (w.waits.filter (· != (device, audience))).any (·.1 == device) with
  | true =>
    have notDue : due Rules.correct w device
        (w.waits.filter (· != (device, audience))) = false := by
      simp only [due, untilNone, ite_true, still, Bool.not_true, Bool.and_false]
    simpa only [act, notDue, Bool.false_eq_true, ite_false] using over
  | false =>
    have whileRead : Rules.correct.whileRead = true := rfl
    cases lost : w.gone with
    | true =>
      have notDue : due Rules.correct w device
          (w.waits.filter (· != (device, audience))) = false := by
        simp only [due, whileRead, lost, Bool.and_self, Bool.not_true, Bool.and_false,
          Bool.false_and]
      simpa only [act, notDue, Bool.false_eq_true, ite_false] using over
    | false =>
      simp only [act, still, lost, Bool.or_self, Bool.false_eq_true, ite_false]
      split <;> exact over

/-- **Counterexample: the joining write at a registration with waits.** Ana's
new laptop has an audience below its app's version as it registers. The write
into it is refused, the registration rolls back with it, and each try finds
the same: the laptop never registers, so it never rebuilds it either. -/
theorem refused_while_waiting :
    ∃ w, trace ⟨true, true, false, true, true⟩ start [.create, .register 1 [7]] = some w ∧
      1 ∉ w.devices ∧ act ⟨true, true, false, true, true⟩ w (.register 1 [7]) = w := by
  exact ⟨_, rfl, by decide, by decide⟩

/-- **Counterexample: the write once the registration's waits have ended.**
Ana's new laptop registers with circle 7 waiting, and circle 8 starts to wait
later. The slot that deletes circle 7 runs the write, circle 8 refuses it, and
the slot rolls back: the laptop reads no slot after it, and so never rebuilds
circle 8. -/
theorem refused_after_a_later_wait :
    ∃ w, trace ⟨true, true, true, false, true⟩ start
        [.create, .register 1 [7], .starts 1 8] = some w ∧
      (1, 7) ∈ w.waits ∧ act ⟨true, true, true, false, true⟩ w (.ends 1 7) = w := by
  exact ⟨_, rfl, by decide, by decide⟩

/-- **Counterexample: the owed write after its circle is gone.** Ana's new
laptop registers with circle 7 waiting, and her phone deletes her private
circle, which the facts name. The commit that ends the last wait runs the
write, the deleted circle refuses it, and the commit rolls back on each
try. -/
theorem refused_after_deletion :
    ∃ w, trace ⟨true, true, true, true, false⟩ start
        [.create, .register 1 [7], .goes] = some w ∧
      (1, 7) ∈ w.waits ∧ act ⟨true, true, true, true, false⟩ w (.ends 1 7) = w := by
  exact ⟨_, rfl, by decide, by decide⟩

/-- Nothing for a restored device to find: the facts are in no member's
state, no device holds a record of them, no profile row landed, and nothing
is queued. -/
structure Lost (w : World) : Prop where
  facts : w.facts = false
  phone : w.phone = false
  owed : w.owed = false
  landed : w.landed = false
  has : w.has = []
  admitted : w.admitted = true
  one : 1 ∈ w.devices
  nothing : w.waiting = []

theorem lost_stays (R : Rules) (w : World) (a : Act) (lost : Lost w)
    (e : enabled w a = true) : Lost (act R w a) := by
  obtain ⟨facts, phone, owed, landed, has, admitted, one, nothing⟩ := lost
  cases a with
  | admission _ => simp [enabled, admitted] at e
  | create => simp [enabled, admitted] at e
  | phoneWrites => simp [enabled, phone] at e
  | land => simp [enabled, owed] at e
  | lose =>
    refine ⟨by simp [act, facts], by simp [act], by simp [act], by simp [act, landed],
      by simp [act, has], by simp [act, admitted], ?_, by simp [act, nothing]⟩
    show 1 ∈ w.devices.filter (· != 0)
    exact List.mem_filter.mpr ⟨one, by decide⟩
  | register d below =>
    refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩ <;>
      simp [act, facts, phone, owed, landed, has, admitted, one, nothing]
  | starts d audience =>
    exact ⟨facts, phone, owed, landed, has, admitted, one, nothing⟩
  | ends d audience =>
    have notDue : due R w d (w.waits.filter (· != (d, audience))) = false := by
      simp [due, nothing]
    simp only [act, notDue, Bool.false_eq_true, ite_false]
    exact ⟨facts, phone, owed, landed, has, admitted, one, nothing⟩
  | goes => exact ⟨facts, phone, owed, landed, has, admitted, one, nothing⟩

theorem trace_lost (R : Rules) : ∀ (rest : List Act) (w w' : World), Lost w →
    trace R w rest = some w' → Lost w'
  | [], w, w', lost, h => by simp [trace] at h; subst h; exact lost
  | a :: rest, w, w', lost, h => by
    simp only [trace] at h
    split at h
    · rename_i e
      exact trace_lost R rest _ _ (lost_stays R w a lost e) h
    · cases h

/-- **Counterexample: the facts on the joining phone alone.** Dan's phone
applies his admission and is lost before the app writes his profile. His
laptop, restored from his code, registers with his member id and finds no
profile: the facts went with the phone. In every extension no profile row ever
lands and no device of his has one. -/
theorem device_record_lost :
    ∃ w, trace ⟨false, true, true, true, true⟩ start [.admission [], .lose, .register 1 []] = some w ∧
      1 ∈ w.devices ∧
      ∀ rest w', trace ⟨false, true, true, true, true⟩ w rest = some w' →
        1 ∈ w'.devices ∧ w'.landed = false ∧ w'.has = [] := by
  refine ⟨_, rfl, by decide, ?_⟩
  intro rest w' h
  have lost := trace_lost _ rest _ w' ⟨rfl, rfl, rfl, rfl, rfl, rfl, by decide, rfl⟩ h
  exact ⟨lost.one, lost.landed, lost.has⟩

/-- **Counterexample: no facts in slot 1.** Ana creates Household on her
laptop, and her first write queues her profile. The laptop is lost before the
write lands. Her phone, restored from her code, registers with her member id
and finds no profile: slot 1 recorded no facts for a joining write to read. In
every extension no profile row ever lands and no device of hers has one. -/
theorem creator_profile_lost :
    ∃ w, trace ⟨true, false, true, true, true⟩ start [.create, .lose, .register 1 []] = some w ∧
      1 ∈ w.devices ∧
      ∀ rest w', trace ⟨true, false, true, true, true⟩ w rest = some w' →
        1 ∈ w'.devices ∧ w'.landed = false ∧ w'.has = [] := by
  refine ⟨_, rfl, by decide, ?_⟩
  intro rest w' h
  have lost := trace_lost _ rest _ w' ⟨rfl, rfl, rfl, rfl, rfl, rfl, by decide, rfl⟩ h
  exact ⟨lost.one, lost.landed, lost.has⟩

end CovenSequence.JoiningWrite
