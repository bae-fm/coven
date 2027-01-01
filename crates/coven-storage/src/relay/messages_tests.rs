use super::*;

fn read(hex: &str) -> Result<FromRelay, NoMessage> {
    FromRelay::read(Bytes::from(hex::decode(hex).unwrap()))
}

/// Each message of the relay, as its protocol writes it.
#[test]
fn reads_what_the_relay_writes() {
    let phone = "22".repeat(32);
    let challenge = "33".repeat(32);
    let id = PhoneId([0x22; 32]);
    let until = UNIX_EPOCH + Duration::from_secs(1_798_848_000);
    assert_eq!(read(&format!("01{challenge}")), Ok(FromRelay::Challenge([0x33; 32])));
    assert_eq!(read("02"), Ok(FromRelay::Vouches(Vec::new())));
    assert_eq!(
        read(&format!("02{phone}000000006b381200")),
        Ok(FromRelay::Vouches(vec![(id, UNIX_EPOCH + Duration::from_secs(0x6b38_1200))]))
    );
    assert_eq!(
        read(&format!("03{phone}{challenge}")),
        Ok(FromRelay::AgreementAsked(id, [0x33; 32]))
    );
    assert_eq!(read(&format!("04{phone}")), Ok(FromRelay::AgreementEnded(id)));
    assert_eq!(read(&format!("0a{phone}")), Ok(FromRelay::AgreementNotEnded(id)));
    assert_eq!(read("0500000007"), Ok(FromRelay::Opened(7)));
    let ended = hex::encode(1_798_848_000_u64.to_be_bytes());
    assert_eq!(
        read(&format!("06000000070fac{ended}")),
        Ok(FromRelay::Ended(7, Closed { reason: Some(Reason::DayLimit), until: Some(until) }))
    );
    assert_eq!(read("1000000000abcd"), Ok(FromRelay::Data(0, Bytes::from_static(&[0xab, 0xcd]))));
    assert_eq!(read("110000000000010000"), Ok(FromRelay::Grant(0, 65_536)));
    assert_eq!(read("08"), Ok(FromRelay::Enrolled));
    assert_eq!(read(&format!("09{ended}")), Ok(FromRelay::Vouched(until)));
    let closed = Closed { reason: Some(Reason::TenComputers), until: Some(until) };
    assert_eq!(read(&format!("070fc2{ended}")), Ok(FromRelay::Refused(closed)));
}

/// A message with too few or too many bytes, or of another kind, is none.
#[test]
fn refuses_what_no_relay_writes() {
    for message in ["", "01", "0500000007ff", "1000000000", "02ff", "20", "ff00", "0800", "070fc2"]
    {
        assert_eq!(read(message), Err(NoMessage), "{message}");
    }
    let vouch_without_end = format!("02{}{}", "22".repeat(32), "00".repeat(8));
    assert_eq!(read(&vouch_without_end), Err(NoMessage));
}

#[test]
fn writes_what_the_relay_reads() {
    let id = PhoneId([0x22; 32]);
    let (phone, challenge) = ("22".repeat(32), "33".repeat(32));
    let signature = "44".repeat(64);
    let messages = [
        (ToRelay::Proof([0x44; 64]), format!("20{signature}")),
        (ToRelay::Agree(id, [0x33; 32], [0x44; 64]), format!("21{phone}{challenge}{signature}")),
        (ToRelay::Disagree(id, [0x33; 32]), format!("22{phone}{challenge}")),
        (ToRelay::EndAgreement(id), format!("23{phone}")),
        (ToRelay::EndStream(7), "2400000007".into()),
        (ToRelay::Data(7, Bytes::from_static(&[0xab])), "1000000007ab".into()),
        (ToRelay::Grant(7, 65_536), "110000000700010000".into()),
        (ToRelay::Enroll(PhonePlatform::Apple, vec![0xab]), "3001ab".into()),
        (ToRelay::Enroll(PhonePlatform::Android, vec![0xab]), "3002ab".into()),
    ];
    for (message, written) in messages {
        assert_eq!(hex::encode(message.write()), written);
    }
}

/// A request names the computer, and its signature follows.
#[test]
fn a_phones_request_names_the_computer() {
    let computer = coven_crypto::ComputerKeys::generate().unwrap().public();
    for (asks, kind) in [(PhoneAsks::Vouch, 49), (PhoneAsks::Renew, 50), (PhoneAsks::Read, 51)] {
        let request = asks.of(&computer);
        assert_eq!(request, *[&[kind], &computer.as_bytes()[..]].concat());
        let written = ToRelay::Request(request, vec![0xab]).write();
        assert_eq!(written, [&request[..], &[0xab]].concat());
    }
}

/// An id has one text.
#[test]
fn a_phones_id_is_lowercase_hexadecimal() {
    let id = PhoneId([0xab; 32]);
    assert_eq!(PhoneId::try_from(id.to_string()), Ok(id));
    for text in ["AB".repeat(32), "ab".repeat(31), "zz".repeat(32)] {
        assert_eq!(PhoneId::try_from(text), Err(InvalidPhoneId));
    }
}
