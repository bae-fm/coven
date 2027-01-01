//! A phone that vouches through the relay in this process, for a computer whose
//! socket is the one that serves.

use super::*;
use crate::relay::agreements::tests::PHONE;
use crate::relay::computer::tests::Mac;
use crate::{RelayAnswers, RelayServing, TestKey, TestKeyAnswers};
use coven_crypto::ComputerKeys;
use coven_foundation::clock::{within, Clock};
use std::time::UNIX_EPOCH;

/// A time that the relay names, in seconds.
const NAMED: u64 = 5000;

/// Ana's Mac at the relay, her phone's key, and what becomes of its id.
struct Household {
    mac: Mac,
    key: Arc<TestKey>,
    gave: Gave,
}

/// Gives the Mac the phone's id, where the test lets it.
struct Gives<'a>(&'a Household);

#[async_trait::async_trait]
impl GivesPhone for Gives<'_> {
    async fn give(&self, phone: PhoneId) -> Gave {
        if self.0.gave == Gave::Kept {
            self.0.mac.record.agreements.give(PHONE, phone).await.unwrap();
        }
        self.0.gave
    }
}

impl Household {
    async fn new() -> Self {
        let mut mac = Mac::new(RelayAnswers::Well).await;
        mac.shows(RelayServing::Open).await;
        Self { mac, key: TestKey::new(), gave: Gave::Kept }
    }

    /// One whose phone the relay knows.
    async fn enrolled() -> Self {
        let house = Self::new().await;
        house.vouches().await;
        house
    }

    fn phone(&self) -> Phone {
        let mac = &self.mac;
        Phone::new(mac.relay.named(), self.key.clone(), mac.clock.clone(), mac.bugs.clone())
    }

    async fn tries(&self, asks: PhoneAsks) -> Tried {
        let (phone, computer) = (self.phone(), self.mac.keys.public());
        let gives = Gives(self);
        let (tried, id) = within(phone.vouch(&computer, asks, &gives)).await.expect("it ends");
        if let Tried::Vouched(until) = tried {
            let ends = self.mac.relay.vouch_of(&computer, id.expect("it has a key")).unwrap();
            assert_eq!(until, UNIX_EPOCH + Duration::from_secs(ends));
        }
        tried
    }

    async fn vouches(&self) {
        let tried = self.tries(PhoneAsks::Vouch).await;
        assert!(matches!(tried, Tried::Vouched(_)), "{tried:?}");
    }

    /// The kinds of the messages that the phone sent since the last call.
    fn heard(&self) -> Vec<u8> {
        self.mac.relay.take_heard_of_phones()
    }

    fn after(&self, seconds: u64) -> SystemTime {
        self.mac.clock.now() + Duration::from_secs(seconds)
    }
}

#[tokio::test]
async fn a_first_vouch_enrolls_the_key_and_later_requests_use_it() {
    let house = Household::new().await;
    house.vouches().await;
    assert!(matches!(house.key.state(), VouchingKeyState::Enrolled(_)));
    house.mac.relay.vouches_end(5_000_000_000);
    let renewed = Tried::Vouched(UNIX_EPOCH + Duration::from_secs(5_000_000_000));
    assert_eq!(house.tries(PhoneAsks::Renew).await, renewed);
    assert_eq!(house.heard(), [48, 49, 50]);
    assert!(house.mac.bugs.take().is_empty());
}

/// Two stores on one phone need the key at once. It is enrolled once, and its
/// count rises with each request.
#[tokio::test]
async fn two_stores_share_one_key() {
    let house = Household::new().await;
    let another = Mac::new(RelayAnswers::Well).await;
    let second = ComputerKeys::generate().unwrap().public();
    let phone = Phone::new(
        house.mac.relay.named(),
        house.key.clone(),
        another.clock.clone(),
        another.bugs.clone(),
    );
    let gives = Gives(&house);
    let both =
        async { tokio::join!(house.vouches(), phone.vouch(&second, PhoneAsks::Vouch, &gives)) };
    // The second computer isn't at the relay.
    let ((), (tried, _)) = within(both).await.unwrap();
    assert_eq!(tried, Tried::Unanswered);
    assert_eq!(house.heard(), [48, 49, 49]);
    assert!(another.bugs.take().is_empty());
}

/// The relay's answer to the enrollment is lost. The phone asks the relay whether
/// it has the key, and attests another one only where it doesn't.
#[tokio::test]
async fn an_enrollment_whose_answer_was_lost_is_looked_up() {
    let house = Household::new().await;
    house.mac.relay.answer_phones([None]);
    assert_eq!(house.tries(PhoneAsks::Vouch).await, Tried::Unanswered);
    let sent = house.key.state();
    assert!(matches!(sent, VouchingKeyState::Sent(_)));
    house.vouches().await;
    assert_eq!(house.heard(), [48, 51, 49]);
    let (VouchingKeyState::Sent(sent), VouchingKeyState::Enrolled(now)) = (sent, house.key.state())
    else {
        panic!("the key is enrolled")
    };
    assert_eq!(sent, now);

    // The relay failed before it kept the key.
    let house = Household::new().await;
    house.mac.relay.answer_phones([Some((4005, 0))]);
    assert_eq!(house.tries(PhoneAsks::Vouch).await, Tried::Unanswered);
    // Another refusal of the look-up says nothing of the key.
    house.mac.relay.answer_phones([Some((4032, NAMED))]);
    let until = UNIX_EPOCH + Duration::from_secs(NAMED);
    assert_eq!(house.tries(PhoneAsks::Vouch).await, Tried::TooManyRequests(until));
    assert!(matches!(house.key.state(), VouchingKeyState::Sent(_)));
    house.vouches().await;
    assert_eq!(house.heard(), [48, 51, 51, 48, 49]);
}

#[tokio::test]
async fn a_key_that_a_side_lost_makes_way_for_another_one() {
    let house = Household::enrolled().await;
    house.heard();
    house.mac.relay.forget_phones();
    house.vouches().await;
    assert_eq!(house.heard(), [49, 48, 49]);
    house.key.answer(TestKeyAnswers::KeyGone);
    house.vouches().await;
    assert_eq!(house.heard(), [48, 49]);
}

/// When the phone asks again after a limit.
enum Then {
    /// At this time, in seconds.
    At(u64),
    /// So many seconds from now.
    In(u64),
}

impl Then {
    fn of(self, house: &Household) -> SystemTime {
        match self {
            Self::At(seconds) => UNIX_EPOCH + Duration::from_secs(seconds),
            Self::In(seconds) => house.after(seconds),
        }
    }
}

/// The relay refuses a request with `code` and the time `at`, which leads to what
/// `tried` says. The key stays.
async fn a_refusal_of_a_request(code: u16, at: u64, tried: impl FnOnce(&Household) -> Tried) {
    let house = Household::enrolled().await;
    house.mac.relay.answer_phones([Some((code, at))]);
    assert_eq!(house.tries(PhoneAsks::Renew).await, tried(&house));
    assert!(matches!(house.key.state(), VouchingKeyState::Enrolled(_)));
    assert!(house.mac.bugs.take().is_empty());
}

async fn a_refusal_that_says_nothing_of_the_phone(code: u16) {
    a_refusal_of_a_request(code, 0, |_| Tried::Unanswered).await;
}

async fn a_refusal_for_lack_of_a_vouch(code: u16) {
    a_refusal_of_a_request(code, 0, |_| Tried::NoVouch).await;
}

async fn too_many_requests(at: u64, then: Then) {
    a_refusal_of_a_request(4032, at, |house| Tried::TooManyRequests(then.of(house))).await;
}

async fn too_many_computers(at: u64, then: Then) {
    a_refusal_of_a_request(4034, at, |house| Tried::TooManyComputers(then.of(house))).await;
}

async fn no_place(at: u64, then: Option<Then>) {
    a_refusal_of_a_request(4033, at, |house| Tried::NoPlace(then.map(|then| then.of(house)))).await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_refusal_that_says_nothing_of_the_phone;
    a_phone_that_was_silent_tries_again(4002);
    a_failed_relay_is_tried_again(4005);
    too_many_connections_are_tried_again(4006);
    too_many_enrollments_are_tried_again(4020);
    a_relay_with_old_lists_is_tried_again(4022);
    a_computer_that_is_not_there_is_tried_again(4035);
    a_computer_that_disagrees_is_tried_again(4036);
    a_computer_that_does_not_answer_is_tried_again(4037);
}

coven_foundation::test_cases! {
    tokio::test;
    a_refusal_for_lack_of_a_vouch;
    an_expired_vouch_is_none(4038);
    an_ended_vouch_is_none(4039);
    a_missing_vouch_is_none(4040);
}

coven_foundation::test_cases! {
    tokio::test;
    too_many_requests;
    too_many_requests_wait_for_the_relays_time(NAMED, Then::At(NAMED));
    too_many_requests_with_no_time_wait_an_hour(0, Then::In(3600));
    too_many_requests_until_a_past_time_wait_an_hour(1, Then::In(3600));
}

coven_foundation::test_cases! {
    tokio::test;
    too_many_computers;
    a_months_computers_wait_for_the_relays_time(9_000_000, Then::At(9_000_000));
    a_months_computers_with_a_past_time_wait_a_day(1, Then::In(86400));
}

coven_foundation::test_cases! {
    tokio::test;
    no_place;
    a_place_is_free_at_the_relays_time(NAMED, Some(Then::At(NAMED)));
    a_past_time_says_nothing_of_a_place(1, None);
}

/// The relay refuses the phone of `house` for good at its next message.
async fn nothing_follows(house: Household, code: u16, refusal: VouchingRefusal) {
    house.heard();
    house.mac.relay.answer_phones([Some((code, 0))]);
    assert_eq!(house.tries(PhoneAsks::Vouch).await, Tried::Refused(refusal));
    assert_eq!(house.key.state(), VouchingKeyState::Refused(refusal));
    assert_eq!(house.heard().len(), 1);
    assert_eq!(house.tries(PhoneAsks::Vouch).await, Tried::Refused(refusal));
    assert!(house.heard().is_empty());
    house.key.try_again();
    house.vouches().await;
}

async fn a_lasting_refusal_of_an_enrollment(code: u16, refusal: VouchingRefusal) {
    nothing_follows(Household::new().await, code, refusal).await;
}

async fn a_lasting_refusal_of_a_vouch(code: u16, refusal: VouchingRefusal) {
    nothing_follows(Household::enrolled().await, code, refusal).await;
}

coven_foundation::test_cases! {
    tokio::test;
    a_lasting_refusal_of_an_enrollment;
    a_platform_that_is_off_enrolls_nothing_more(4021, VouchingRefusal::CannotAttest);
    another_app_enrolls_nothing_more(4024, VouchingRefusal::CannotAttest);
    a_development_build_enrolls_nothing_more(4025, VouchingRefusal::CannotAttest);
    an_unlocked_phone_enrolls_nothing_more(4026, VouchingRefusal::CannotAttest);
    a_revoked_phone_enrolls_nothing_more(4027, VouchingRefusal::Revoked);
}

coven_foundation::test_cases! {
    tokio::test;
    a_lasting_refusal_of_a_vouch;
    a_platform_that_is_off_vouches_no_more(4021, VouchingRefusal::CannotAttest);
    another_app_vouches_no_more(4024, VouchingRefusal::CannotAttest);
    a_development_build_vouches_no_more(4025, VouchingRefusal::CannotAttest);
    an_unlocked_phone_vouches_no_more(4026, VouchingRefusal::CannotAttest);
    a_revoked_phone_vouches_no_more(4027, VouchingRefusal::Revoked);
}

#[tokio::test]
async fn an_attestation_that_the_relay_refuses_is_made_once_more() {
    let house = Household::new().await;
    house.mac.relay.answer_phones([Some((4023, 0))]);
    house.vouches().await;
    assert_eq!(house.heard(), [48, 48, 49]);

    let house = Household::new().await;
    house.mac.relay.answer_phones([Some((4023, 0)), Some((4023, 0))]);
    let refusal = Tried::Refused(VouchingRefusal::CannotAttest);
    assert_eq!(house.tries(PhoneAsks::Vouch).await, refusal);
    assert_eq!(house.heard(), [48, 48]);
}

#[tokio::test]
async fn a_phone_that_gives_no_key_sends_the_relay_nothing() {
    let house = Household::new().await;
    house.key.answer(TestKeyAnswers::NoAnswer);
    assert_eq!(house.tries(PhoneAsks::Vouch).await, Tried::Unanswered);
    assert_eq!(house.key.state(), VouchingKeyState::NotEnrolled);
    house.key.answer(TestKeyAnswers::CannotAttest);
    let refusal = Tried::Refused(VouchingRefusal::CannotAttest);
    assert_eq!(house.tries(PhoneAsks::Vouch).await, refusal);
    assert!(house.heard().is_empty());
}

/// The Mac disagrees for a phone that it doesn't know. Whether the phone can
/// mend that itself depends on whether the Mac has its id.
#[tokio::test]
async fn a_computer_disagrees_for_a_phone_that_it_does_not_know() {
    let mut house = Household::new().await;
    house.gave = Gave::NoConnection;
    assert_eq!(house.tries(PhoneAsks::Vouch).await, Tried::NeedsConnection);
    // The Mac answered and failed to keep the id: the relay isn't asked.
    house.gave = Gave::Failed;
    house.heard();
    assert_eq!(house.tries(PhoneAsks::Vouch).await, Tried::Unanswered);
    assert!(house.heard().is_empty());
    house.gave = Gave::Kept;
    house.vouches().await;
    // The Mac knows the key now, so no connection is needed.
    house.gave = Gave::NoConnection;
    house.vouches().await;
}

async fn a_broken_protocol_is_reported(code: u16) {
    let house = Household::enrolled().await;
    house.mac.relay.answer_phones([Some((code, 0))]);
    assert_eq!(house.tries(PhoneAsks::Renew).await, Tried::Fault);
    assert_eq!(house.mac.bugs.take().len(), 1);
}

coven_foundation::test_cases! {
    tokio::test;
    a_broken_protocol_is_reported;
    a_message_that_the_relay_cannot_read_is_reported(4000);
    a_wrong_signature_is_reported(4031);
}

/// The relay's first message has to be a challenge.
#[tokio::test]
async fn a_relay_that_begins_with_no_challenge_is_reported() {
    let house = Household::new().await;
    house.mac.relay.answer_phone_connections(RelayAnswers::NoChallenge);
    assert_eq!(house.tries(PhoneAsks::Vouch).await, Tried::Fault);
    assert_eq!(house.mac.bugs.take().len(), 1);
    assert_eq!(house.key.state(), VouchingKeyState::NotEnrolled);
}

async fn a_connection_that_fails_leaves_the_key_as_it_is(answers: RelayAnswers) {
    let house = Household::new().await;
    house.mac.relay.answer_phone_connections(answers);
    assert_eq!(house.tries(PhoneAsks::Vouch).await, Tried::Unanswered);
    assert_eq!(house.key.state(), VouchingKeyState::NotEnrolled);
}

coven_foundation::test_cases! {
    tokio::test;
    a_connection_that_fails_leaves_the_key_as_it_is;
    a_relay_out_of_reach_leaves_the_key_as_it_is(RelayAnswers::Unreachable);
    a_relay_that_closes_leaves_the_key_as_it_is(RelayAnswers::Closes(4006, 0));
}
