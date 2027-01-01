use super::*;
use crate::computer::ComputerTls;
use coven_crypto::ComputerKeys;
use coven_foundation::clock::within;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// A server on the loopback that answers one request with `answer`, in which
/// `{accept}` stands for the answer that the request's key asks for, and then
/// sends back what it gets.
async fn server(answer: &'static str) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/device/00", listener.local_addr().unwrap());
    drop(tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(stream.read_u8().await.unwrap());
        }
        let request = String::from_utf8(request).unwrap();
        let header = |name: &str| {
            let found = request.lines().filter_map(|line| line.split_once(": "));
            found.into_iter().find(|(named, _)| named.eq_ignore_ascii_case(name)).unwrap().1
        };
        assert!(request.starts_with("GET /device/00 HTTP/1.1\r\n"), "{request}");
        assert_eq!((header("upgrade"), header("connection")), ("websocket", "Upgrade"));
        assert_eq!(header("sec-websocket-version"), "13");
        let accept = derive_accept_key(header("sec-websocket-key").as_bytes());
        stream.write_all(answer.replace("{accept}", &accept).as_bytes()).await.unwrap();
        let (mut read, mut write) = stream.split();
        tokio::io::copy(&mut read, &mut write).await.unwrap();
    }));
    url
}

#[tokio::test]
async fn a_websocket_carries_bytes_once_its_handshake_is_done() {
    let url = server(
        "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
         Sec-WebSocket-Accept: {accept}\r\n\r\n",
    )
    .await;
    let mut stream = within(HttpsRelays::new().upgraded(url)).await.unwrap().unwrap();
    stream.write_all(b"there and back").await.unwrap();
    let mut heard = [0; 14];
    within(stream.read_exact(&mut heard)).await.unwrap().unwrap();
    assert_eq!(&heard, b"there and back");
}

/// An answer that is no WebSocket's opens none.
async fn another_answer_opens_nothing(answer: &'static str) {
    let url = server(answer).await;
    assert!(within(HttpsRelays::new().upgraded(url)).await.unwrap().is_err());
}

coven_foundation::test_cases! {
    tokio::test;
    another_answer_opens_nothing;
    a_page_opens_nothing("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");
    a_redirect_opens_nothing(
        "HTTP/1.1 302 Found\r\nLocation: https://example.com/\r\nContent-Length: 0\r\n\r\n"
    );
    an_answer_to_another_key_opens_nothing(
        "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
         Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n"
    );
}

/// The exception that lets a device accept its computer's bare key holds for the
/// connection to the computer alone: a relay that speaks HTTP and shows such a
/// key is refused.
#[tokio::test]
async fn a_computers_key_is_no_relays_certificate() {
    let tls = ComputerTls::speaking(&ComputerKeys::generate().unwrap(), b"http/1.1").unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("https://{}/device/00", listener.local_addr().unwrap());
    let meeting = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        tls.meet(stream).await.is_ok()
    });
    let refused = within(HttpsRelays::new().upgraded(url)).await.unwrap().unwrap_err().to_string();
    // The address of a store's computer has its key.
    assert!(!refused.contains("/device"), "{refused}");
    // The cause is there: the two ends share no kind of certificate.
    assert!(refused.contains("HandshakeFailure"), "{refused}");
    assert!(!within(meeting).await.unwrap().unwrap());
}
