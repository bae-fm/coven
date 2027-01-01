//! WebSockets to a relay over HTTPS (§20.2). The handshake is an HTTP request
//! of coven's own client, so the relay's certificate is checked with the
//! platform's verifier, as each other server's is.

use super::error_text::{origin_only, WithCauses};
use super::http_client::{relay_client, TlsSetupError};
use crate::{ByteStream, RelayConnector, RelayName, RelayUnreachable};
use reqwest::header::{
    HeaderName, CONNECTION, SEC_WEBSOCKET_ACCEPT, SEC_WEBSOCKET_KEY, SEC_WEBSOCKET_VERSION, UPGRADE,
};
use reqwest::StatusCode;
use std::sync::{Arc, OnceLock};
use tokio_tungstenite::tungstenite::handshake::{client::generate_key, derive_accept_key};

/// Opens WebSockets to relays over HTTPS.
pub(crate) struct HttpsRelays {
    /// Built for the first connection, and kept with its failure.
    client: OnceLock<Result<reqwest::Client, Arc<TlsSetupError>>>,
}

/// An answer that opens no WebSocket.
#[derive(Debug, thiserror::Error)]
enum NoWebSocket {
    #[error("the relay answered a WebSocket's handshake with the status {0}")]
    Status(StatusCode),
    #[error("the relay's answer to a WebSocket's handshake has no fitting {0} header")]
    Header(HeaderName),
}

impl HttpsRelays {
    pub(crate) fn new() -> Self {
        Self { client: OnceLock::new() }
    }

    async fn upgraded(&self, url: String) -> Result<reqwest::Upgraded, RelayUnreachable> {
        let client = self.client.get_or_init(|| relay_client().map_err(Arc::new)).as_ref();
        let client = client.map_err(|error| RelayUnreachable::new(error.clone()))?;
        let key = generate_key();
        let request = client
            .get(url)
            .header(CONNECTION, "Upgrade")
            .header(UPGRADE, "websocket")
            .header(SEC_WEBSOCKET_VERSION, "13")
            .header(SEC_WEBSOCKET_KEY, &key)
            .build()
            .map_err(failed)?;
        #[allow(
            clippy::disallowed_methods,
            reason = "a WebSocket's own pings find a relay that went silent"
        )]
        let answer = client.execute(request).await.map_err(failed)?;
        check(&answer, &key).map_err(RelayUnreachable::new)?;
        answer.upgrade().await.map_err(failed)
    }
}

/// A failure of the request, with its causes and without the address's path,
/// which has the computer's key.
fn failed(error: reqwest::Error) -> RelayUnreachable {
    RelayUnreachable::new(WithCauses(origin_only(error)))
}

/// Whether `answer` opens the WebSocket that was asked for with `key`.
fn check(answer: &reqwest::Response, key: &str) -> Result<(), NoWebSocket> {
    if answer.status() != StatusCode::SWITCHING_PROTOCOLS {
        return Err(NoWebSocket::Status(answer.status()));
    }
    let has = |name: HeaderName, fits: &dyn Fn(&str) -> bool| {
        let value = answer.headers().get(&name).and_then(|value| value.to_str().ok());
        value.is_some_and(fits).then_some(()).ok_or(NoWebSocket::Header(name))
    };
    has(UPGRADE, &|value| value.eq_ignore_ascii_case("websocket"))?;
    has(SEC_WEBSOCKET_ACCEPT, &|value| value == derive_accept_key(key.as_bytes()))
}

#[async_trait::async_trait]
impl RelayConnector for HttpsRelays {
    async fn open(
        &self,
        relay: &RelayName,
        path: &str,
    ) -> Result<Box<dyn ByteStream>, RelayUnreachable> {
        Ok(Box::new(self.upgraded(format!("https://{relay}{path}")).await?))
    }
}

#[cfg(test)]
#[path = "https_relays_tests.rs"]
mod tests;
