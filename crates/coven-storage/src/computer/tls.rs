//! The TLS 1.3 handshake between a device and a computer that keeps a store
//! (§20.2, Appendix F.1). Each end shows an RFC 7250 raw public key and
//! proves its private half. The device accepts the computer's key and no
//! other, so no certificate and no authority has a part in it: the platform's
//! verifier, which checks each provider's certificate, can't know the key.

use super::dialer::ByteStream;
use coven_crypto::{AccessKey, AccessKeys, ComputerKey, ComputerKeys};
use std::io;
use std::sync::Arc;
use tokio_rustls::rustls::{
    self,
    client::{
        danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
        AlwaysResolvesClientRawPublicKeys, Resumption,
    },
    crypto::{
        aws_lc_rs, verify_tls13_signature_with_raw_key, CryptoProvider, WebPkiSupportedAlgorithms,
    },
    pki_types::{
        CertificateDer, PrivatePkcs8KeyDer, ServerName, SubjectPublicKeyInfoDer, UnixTime,
    },
    server::{
        danger::{ClientCertVerified, ClientCertVerifier},
        AlwaysResolvesServerRawPublicKeys,
    },
    sign::CertifiedKey,
    version::TLS13,
    CertificateError, ClientConfig, DigitallySignedStruct, DistinguishedName, ServerConfig,
    SignatureScheme,
};
use tokio_rustls::{client, server, TlsAcceptor, TlsConnector};

/// The protocol inside the connection, as TLS negotiates it: format.md D15.
const PROTOCOL: &[u8] = b"coven-storage/1";

/// The DER of an Ed25519 public key (RFC 8410) before its 32 bytes, which is
/// the same for each key.
const ED25519_KEY: [u8; 12] = [0x30, 0x2a, 0x30, 5, 6, 3, 0x2b, 0x65, 0x70, 3, 0x21, 0];

/// The 32 bytes of the raw Ed25519 public key that a peer showed.
fn shown_key(shown: &CertificateDer<'_>) -> Result<[u8; 32], rustls::Error> {
    shown
        .strip_prefix(&ED25519_KEY)
        .and_then(|key| key.try_into().ok())
        .ok_or(rustls::Error::InvalidCertificate(CertificateError::BadEncoding))
}

fn crypto() -> Arc<CryptoProvider> {
    Arc::new(aws_lc_rs::default_provider())
}

/// An end's own key, as TLS shows and proves it.
fn own_key(pkcs8: &[u8]) -> Result<Arc<CertifiedKey>, rustls::Error> {
    let key = aws_lc_rs::sign::any_eddsa_type(&PrivatePkcs8KeyDer::from(pkcs8))?;
    let public = key
        .public_key()
        .ok_or_else(|| rustls::Error::General("an Ed25519 key without its public half".into()))?;
    Ok(Arc::new(CertifiedKey::new(vec![CertificateDer::from(public.as_ref().to_vec())], key)))
}

/// What both ends check of the other's key: that the peer has its private
/// half.
#[derive(Debug)]
struct ProvenKey(WebPkiSupportedAlgorithms);

impl ProvenKey {
    fn new(crypto: &CryptoProvider) -> Self {
        Self(crypto.signature_verification_algorithms)
    }

    fn verify(
        &self,
        message: &[u8],
        shown: &CertificateDer<'_>,
        signed: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        let key = SubjectPublicKeyInfoDer::from(shown.as_ref());
        verify_tls13_signature_with_raw_key(message, &key, signed, &self.0)
    }
}

/// The refusal of the older handshake, which these ends never negotiate.
fn older_handshake() -> rustls::Error {
    rustls::Error::General("the peer spoke a version of TLS before 1.3".into())
}

/// Accepts the computer that has the store's key, by that key alone.
#[derive(Debug)]
struct TheComputer {
    key: ComputerKey,
    proven: ProvenKey,
}

impl ServerCertVerifier for TheComputer {
    fn verify_server_cert(
        &self,
        shown: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _name: &ServerName<'_>,
        _ocsp: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        if shown_key(shown)? == *self.key.as_bytes() {
            Ok(ServerCertVerified::assertion())
        } else {
            Err(CertificateError::ApplicationVerificationFailure.into())
        }
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _shown: &CertificateDer<'_>,
        _signed: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Err(older_handshake())
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        shown: &CertificateDer<'_>,
        signed: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.proven.verify(message, shown, signed)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![SignatureScheme::ED25519]
    }

    fn requires_raw_public_keys(&self) -> bool {
        true
    }
}

/// Accepts a peer that proves an access key. Whether the key is a device's is
/// asked after the handshake, of the statement that names it.
#[derive(Debug)]
struct SomeDevice(ProvenKey);

impl ClientCertVerifier for SomeDevice {
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        shown: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _now: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        shown_key(shown).map(|_| ClientCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _shown: &CertificateDer<'_>,
        _signed: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Err(older_handshake())
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        shown: &CertificateDer<'_>,
        signed: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify(message, shown, signed)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![SignatureScheme::ED25519]
    }

    fn requires_raw_public_keys(&self) -> bool {
        true
    }
}

/// A device's end of the handshake with one computer.
#[derive(Clone)]
pub(super) struct DeviceTls(TlsConnector);

impl DeviceTls {
    /// Prove `access` to the computer that has `key`.
    pub(super) fn new(key: ComputerKey, access: &AccessKeys) -> Result<Self, rustls::Error> {
        let crypto = crypto();
        let own = own_key(&access.to_pkcs8())?;
        let mut config = ClientConfig::builder_with_provider(crypto.clone())
            .with_protocol_versions(&[&TLS13])?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(TheComputer {
                key,
                proven: ProvenKey::new(&crypto),
            }))
            .with_client_cert_resolver(Arc::new(AlwaysResolvesClientRawPublicKeys::new(own)));
        config.alpn_protocols = vec![PROTOCOL.to_vec()];
        // A resumed session would skip both proofs.
        config.resumption = Resumption::disabled();
        // The handshake names no server: the key says which computer it is.
        config.enable_sni = false;
        Ok(Self(TlsConnector::from(Arc::new(config))))
    }

    /// Meet the computer over `stream`.
    pub(super) async fn meet(
        &self,
        stream: Box<dyn ByteStream>,
    ) -> io::Result<client::TlsStream<Box<dyn ByteStream>>> {
        // rustls takes a name also where it sends none.
        let name = ServerName::try_from("coven").expect("a DNS name");
        self.0.connect(name, stream).await
    }
}

/// The end of the computer that keeps the store.
#[derive(Clone)]
pub(crate) struct ComputerTls(TlsAcceptor);

impl ComputerTls {
    /// Prove `keys` to the devices that connect.
    pub(crate) fn new(keys: &ComputerKeys) -> Result<Self, rustls::Error> {
        Self::speaking(keys, PROTOCOL)
    }

    /// The same for peers that speak `protocol`.
    pub(crate) fn speaking(keys: &ComputerKeys, protocol: &[u8]) -> Result<Self, rustls::Error> {
        let crypto = crypto();
        let own = own_key(&keys.to_pkcs8())?;
        let mut config = ServerConfig::builder_with_provider(crypto.clone())
            .with_protocol_versions(&[&TLS13])?
            .with_client_cert_verifier(Arc::new(SomeDevice(ProvenKey::new(&crypto))))
            .with_cert_resolver(Arc::new(AlwaysResolvesServerRawPublicKeys::new(own)));
        config.alpn_protocols = vec![protocol.to_vec()];
        config.send_tls13_tickets = 0;
        Ok(Self(TlsAcceptor::from(Arc::new(config))))
    }

    /// Meet a peer over `stream`, and learn the access key it proved.
    pub(crate) async fn meet<S: ByteStream>(
        &self,
        stream: S,
    ) -> io::Result<(server::TlsStream<S>, AccessKey)> {
        let stream = self.0.accept(stream).await?;
        let shown = stream
            .get_ref()
            .1
            .peer_certificates()
            .and_then(|shown| shown.first())
            .ok_or_else(|| io::Error::other("the peer proved no access key"))?;
        let key = shown_key(shown).map_err(io::Error::other)?;
        let key = AccessKey::from_bytes(key).map_err(io::Error::other)?;
        Ok((stream, key))
    }
}
