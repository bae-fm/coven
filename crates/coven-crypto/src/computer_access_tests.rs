use super::*;
use uuid::Uuid;

const STORE: StoreId = StoreId(Uuid::from_u128(1));
const MEMBER: MemberId = MemberId(Uuid::from_u128(2));
const INVITE: InviteId = InviteId(Uuid::from_u128(3));
const DEVICE: DeviceId = DeviceId(7);

fn refused(checked: Result<(), CryptoError>) {
    assert!(matches!(checked, Err(CryptoError::Signature)), "{checked:?}");
}

/// A statement serves the store, the computer and the access key that it
/// names, also after it crossed the network, and no other.
#[test]
fn an_access_statement_names_one_connection() {
    let (keys, computer) = (MemberKeys::from_seed(1), ComputerKeys::generate().unwrap().public());
    let access = AccessKeys::generate().unwrap().public();
    let signed = AccessStatement::sign(MEMBER, &keys, STORE, &computer, DEVICE, &access);
    let sent = serde_json::to_vec(&signed).unwrap();
    let read: AccessStatement = serde_json::from_slice(&sent).unwrap();
    assert_eq!(read, signed);
    read.verify(STORE, &computer, &access).unwrap();

    let other_access = AccessKeys::generate().unwrap().public();
    refused(read.verify(STORE, &computer, &other_access));
    refused(read.verify(STORE, &ComputerKeys::generate().unwrap().public(), &access));
    refused(read.verify(StoreId(Uuid::from_u128(9)), &computer, &access));
    for other in [
        AccessStatement { device: DeviceId(8), ..read.clone() },
        AccessStatement { member: MemberId(Uuid::from_u128(9)), ..read.clone() },
        AccessStatement { signing: MemberKeys::from_seed(2).public_keys().signing, ..read },
    ] {
        refused(other.verify(STORE, &computer, &access));
    }
}

/// A code's statement is its maker's, with the fields that the code has.
#[test]
fn a_code_statement_covers_its_path_and_expiry() {
    let (keys, computer) = (MemberKeys::from_seed(1), ComputerKeys::generate().unwrap().public());
    let maker = keys.public_keys().signing;
    let signed = CodeStatement::sign(&keys, STORE, &computer, MEMBER, DEVICE, INVITE, 1_800);
    let read = CodeStatement::from_code(MEMBER, DEVICE, INVITE, 1_800, signed.signature().clone());
    assert_eq!(read, signed);
    read.verify(&maker, STORE, &computer).unwrap();
    refused(read.verify(&MemberKeys::from_seed(2).public_keys().signing, STORE, &computer));
    refused(read.verify(&maker, StoreId(Uuid::from_u128(9)), &computer));
    for other in [
        CodeStatement { expires_at: 1_801, ..read.clone() },
        CodeStatement { invite: InviteId(Uuid::from_u128(9)), ..read.clone() },
        CodeStatement { device: DeviceId(8), ..read },
    ] {
        refused(other.verify(&maker, STORE, &computer));
    }
}

/// The computer's proof names one device of one store.
#[test]
fn a_keeper_proof_names_one_device() {
    let computer = ComputerKeys::generate().unwrap();
    let proof = KeeperProof::sign(&computer, STORE, DEVICE);
    let read = KeeperProof::from_bytes(*proof.as_bytes());
    assert_eq!(read, proof);
    read.verify(&computer.public(), STORE, DEVICE).unwrap();
    refused(read.verify(&computer.public(), STORE, DeviceId(8)));
    refused(read.verify(&computer.public(), StoreId(Uuid::from_u128(9)), DEVICE));
    refused(read.verify(&ComputerKeys::generate().unwrap().public(), STORE, DEVICE));
}

#[test]
fn an_access_pair_is_never_printed() {
    let keys = AccessKeys::generate().unwrap();
    assert_eq!(format!("{keys:?}"), "AccessKeys([REDACTED])");
}
