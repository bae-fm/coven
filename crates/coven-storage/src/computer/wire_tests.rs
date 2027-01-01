use super::*;
use serde::de::DeserializeOwned;

/// Two devices that run different builds read each message alike: each text is
/// what this build reads and writes (format.md D15).
fn keeps<T: Serialize + DeserializeOwned>(texts: &[&str]) {
    for text in texts {
        let message: T =
            serde_json::from_str(text).unwrap_or_else(|error| panic!("{text}: {error}"));
        assert_eq!(&serde_json::to_string(&message).unwrap(), text);
    }
}

const SLOT: &str = r#"{"path":"5d0c8e2a-7b1f-4c3e-9a64-0f2d8b71c3e5/seq/41","size":2150,"stored_at":{"seconds":1800000000,"nanos":500000000},"time_resolution":{"secs":0,"nanos":1},"object_id":"6b7d1c52-94ab-4f0e-8d3c-2a1e5f708192","revision":"0e9a4f61-3c28-4d75-b1e0-7f6c5d4b3a29","replace_token":"0e9a4f61-3c28-4d75-b1e0-7f6c5d4b3a29","checksum":null}"#;

#[test]
fn each_message_keeps_its_text() {
    let signature = "17".repeat(64);
    let hello = format!(
        r#"{{"store":"5d0c8e2a-7b1f-4c3e-9a64-0f2d8b71c3e5","statements":[{{"member":"a2f1c3d4-5b6e-4f70-8192-a3b4c5d6e7f8","device":4242,"signing":"d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a","signature":"{signature}"}}],"code":{{"invite":"c0d1e2f3-a4b5-4c6d-8e7f-90a1b2c3d4e5","device":4242,"member":"a2f1c3d4-5b6e-4f70-8192-a3b4c5d6e7f8","expires_at":1800604800,"signature":"{signature}"}},"addresses":{{"number":3,"full":false,"name":"Living room Mac","external":"household.example.net:4710","local":[],"relay":false}}}}"#
    );
    keeps::<Hello>(&[
        &hello,
        r#"{"store":"5d0c8e2a-7b1f-4c3e-9a64-0f2d8b71c3e5","statements":[],"code":null,"addresses":null}"#,
    ]);
    keeps::<Greeting>(&[
        r#"{"Welcome":{"number":3,"full":true,"name":"Living room Mac","external":"household.example.net:4710","local":["192.168.1.20:4710","[fd00::20]:4710"],"relay":false}}"#,
        r#"{"Refused":{"Stopped":{"kind":"DeviceRemoved","slot":60}}}"#,
        r#"{"Refused":{"Stopped":{"kind":"MemberRemoved","slot":60}}}"#,
        r#"{"Refused":{"Stopped":{"kind":"DeviceReplaced","slot":60}}}"#,
        r#"{"Refused":{"Stopped":{"kind":{"MemberKeysReplaced":{"member":"a2f1c3d4-5b6e-4f70-8192-a3b4c5d6e7f8"}},"slot":60}}}"#,
        r#"{"Refused":{"NotAdmitted":{"ended":true}}}"#,
        r#"{"Refused":"AnotherStore"}"#,
        r#"{"Refused":"Unavailable"}"#,
    ]);
    let replace = format!(r#"{{"Replace":{{"previous":{SLOT},"length":300}}}}"#);
    let upload = r#"{"path":"5d0c8e2a-7b1f-4c3e-9a64-0f2d8b71c3e5/files/4242/c0d1e2f3-a4b5-4c6d-8e7f-90a1b2c3d4e5","id":"6b7d1c52-94ab-4f0e-8d3c-2a1e5f708192","total":20000000,"confirmed":8388608}"#;
    keeps::<Request>(&[
        r#"{"Create":{"path":"5d0c8e2a-7b1f-4c3e-9a64-0f2d8b71c3e5/seq/41","length":2150}}"#,
        &replace,
        r#"{"Status":{"path":"5d0c8e2a-7b1f-4c3e-9a64-0f2d8b71c3e5/seq/41"}}"#,
        r#"{"Read":{"path":"5d0c8e2a-7b1f-4c3e-9a64-0f2d8b71c3e5/seq/41","range":null}}"#,
        r#"{"Read":{"path":"5d0c8e2a-7b1f-4c3e-9a64-0f2d8b71c3e5/seq/41","range":[0,64]}}"#,
        r#"{"List":{"prefix":"5d0c8e2a-7b1f-4c3e-9a64-0f2d8b71c3e5/join-requests/4242/"}}"#,
        r#"{"Delete":{"path":"5d0c8e2a-7b1f-4c3e-9a64-0f2d8b71c3e5/seq/41"}}"#,
        &format!(r#"{{"ResumeUpload":{upload}}}"#),
        &format!(r#"{{"SendPart":{{"upload":{upload},"length":8388608}}}}"#),
        &format!(r#"{{"FinishUpload":{upload}}}"#),
        r#"{"DeviceUploads":{"device":4242}}"#,
        r#"{"EndUpload":{"device":4242,"id":"6b7d1c52-94ab-4f0e-8d3c-2a1e5f708192"}}"#,
        &format!(r#"{{"GivePhone":{{"phone":"{}"}}}}"#, "17".repeat(32)),
    ]);
    keeps::<Reply>(&[
        r#"{"Told":{"number":4,"full":true,"name":"Living room Mac","external":null,"local":["192.168.1.21:4710"],"relay":false}}"#,
        r#"{"Refused":"InviteEnded"}"#,
        r#"{"Refused":"NotAllowed"}"#,
        r#"{"Failed":"AlreadyExists"}"#,
        r#"{"Failed":"Conflict"}"#,
        r#"{"Failed":"NotFound"}"#,
        r#"{"Failed":"InvalidRange"}"#,
        r#"{"Failed":"SessionExpired"}"#,
        r#"{"Failed":"DiskFull"}"#,
        r#"{"Failed":{"Original":"Missing"}}"#,
        r#"{"Failed":{"Original":"Changed"}}"#,
        r#"{"Failed":{"Original":"PermissionDenied"}}"#,
        r#"{"Failed":{"Original":"Unreadable"}}"#,
        r#"{"Failed":"Unavailable"}"#,
        &format!(r#"{{"Created":{SLOT}}}"#),
        &format!(r#"{{"Status":{SLOT}}}"#),
        r#"{"Status":null}"#,
        &format!(r#"{{"Reading":{SLOT}}}"#),
        &format!(r#"{{"Listed":{{"objects":[{SLOT}],"more":true}}}}"#),
        r#"{"Resumed":{"published":false}}"#,
        r#"{"Uploads":["6b7d1c52-94ab-4f0e-8d3c-2a1e5f708192"]}"#,
        r#"{"PhoneKept":{"listed":true}}"#,
        r#"{"PhoneKept":{"listed":null}}"#,
        r#""Done""#,
    ]);
}
